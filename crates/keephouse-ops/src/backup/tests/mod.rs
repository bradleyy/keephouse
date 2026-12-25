mod again;
mod bucket;

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use async_trait::async_trait;
use bucket::{Held, JOB, add_proxy, add_table, restart, servers, until_runs, with_bucket, world};
use keephouse_core::lease::Lock;
use keephouse_core::plan::{Danger, StopFlag};
use keephouse_core::sql::Sql;
use keephouse_core::{ClusterName, Error, Node, Refusal};
use keephouse_testkit::state::{Login, State};
use keephouse_testkit::{Fault, Kind as Call, On, SimCluster, crash_everywhere};

use super::*;
use crate::begin::{MigrationLock, begin};
use crate::testing::{get, rules, set};

struct NoMigrations;

#[async_trait]
impl MigrationLock for NoMigrations {
    async fn holder(&self, _sql: &dyn Sql, _servers: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

fn place() -> Place {
    Place::new("s3://bucket/x", Some("eu-west-1"), &ClusterName::new("sim")).unwrap()
}

/// `kh backup create`, from the first call to the last.
async fn back_up(sim: SimCluster, kind: Kind) -> Result<()> {
    let name = next_name(&sim.op_cx(), &place(), kind).await?;
    let begun = begin(sim.op_cx(), CREATE, &name, "test", &NoMigrations).await?;
    match create(&begun.cx, &place(), &name).await {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

async fn full(sim: SimCluster) -> Result<()> {
    back_up(sim, Kind::Full).await
}

async fn put_back(sim: SimCluster, name: String, wanted: Wanted) -> Result<()> {
    let begun = begin(sim.op_cx(), RESTORE, &wanted.subject(&name), "test", &NoMigrations).await?;
    let plan = restore(&begun.cx, &begun.topology, &begun.operation, &place(), &name, &wanted).await;
    match plan {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

async fn clean(sim: SimCluster, keep: u32) -> Result<()> {
    let begun = begin(sim.op_cx(), PRUNE, "sim", "test", &NoMigrations).await?;
    match prune(&begun.cx, &place(), NonZeroU32::new(keep).unwrap()).await {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// Lose every single reply once, and run the operation again when that makes it fail.
async fn lose_every_reply<Fut: Future<Output = Result<()>>>(
    build: impl AsyncFn() -> SimCluster,
    operation: impl Fn(SimCluster) -> Fut,
    check: impl Fn(&SimCluster),
) {
    let sim = build().await;
    sim.clear_journal();
    operation(sim.clone()).await.unwrap();
    let mut before: BTreeMap<_, u32> = BTreeMap::new();
    for call in sim.journal().0 {
        let skip = before.entry(call.kind.as_str()).or_default();
        let sim = build().await;
        sim.inject(On::next(call.kind).after(*skip), Fault::ReplyLost);
        *skip += 1;
        if operation(sim.clone()).await.is_err()
            && let Err(error) = operation(sim.clone()).await
        {
            panic!("the reply to `{call}` was lost, and running it again failed: {error}\n{}", sim.journal());
        }
        check(&sim);
    }
}

fn entries(sim: &SimCluster) -> Vec<Backup> {
    world(sim, |world| {
        let entries = world.objects.iter().filter_map(|(key, text)| Some((key.strip_prefix("catalogue/")?, text)));
        entries.map(|(key, text)| Backup::parse(key.trim_end_matches(".json"), text).unwrap()).collect()
    })
}

/// Every backup that is listed is complete, and nothing was done twice. A run that ended and could not
/// say so is followed by a backup of its own.
fn assert_backups(sim: &SimCluster) -> usize {
    let entries = entries(sim);
    assert!([1, 2].contains(&entries.len()), "{entries:#?}");
    world(sim, |world| {
        for backup in &entries {
            assert_eq!(backup.shards.iter().map(|s| s.shard.as_str()).collect::<Vec<_>>(), ["1", "2"]);
            for shard in &backup.shards {
                let saved = &world.saved[&backup.folder(shard)];
                assert_eq!(saved.uuid, shard.uuid);
                assert_eq!(saved.tables["app.events"].parts.len(), 3);
            }
        }
        assert!(world.jobs.iter().all(|job| !job.runs()), "a job was left alone");
        assert_eq!(world.jobs.len(), 2 * entries.len(), "a shard was backed up twice");
    });
    entries.len()
}

#[tokio::test(start_paused = true)]
async fn a_backup_survives_a_crash_of_kh_anywhere() {
    let crashes = crash_everywhere(|| with_bucket(2, 1), full, |sim| _ = assert_backups(sim)).await;
    assert!(crashes > 100, "{crashes}");
}

#[tokio::test(start_paused = true)]
async fn a_backup_survives_every_lost_reply() {
    lose_every_reply(async || with_bucket(2, 1), full, |sim| _ = assert_backups(sim)).await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_to_the_start_does_not_end_the_run() {
    let sim = with_bucket(2, 1);
    sim.inject(On::next(Call::Execute).matching("execute BACKUP"), Fault::ReplyLost);
    full(sim.clone()).await.unwrap();
    assert_eq!(assert_backups(&sim), 1);
    lose_everything(&sim);
    sim.inject(On::next(Call::Execute).matching("execute RESTORE ALL"), Fault::ReplyLost);
    put_back(sim.clone(), entries(&sim)[0].name.clone(), Wanted::default()).await.unwrap();
    sim.assert_faults_used();
    assert_eq!(parts(&sim, "s2r1", "app.events"), [1000; 3]);
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_to_the_entry_does_not_cost_another_backup() {
    // Two of them say how the shards began, and the third is the entry. The last run loses both tries.
    for (after, times) in [(0, 1), (2, 1), (2, 2)] {
        let sim = with_bucket(2, 1);
        let write = On::next(Call::Execute).matching("INSERT INTO FUNCTION s3(");
        sim.inject(write.after(after).times(times), Fault::ReplyLost);
        full(sim.clone()).await.unwrap();
        sim.assert_faults_used();
        assert_eq!(assert_backups(&sim), 1);
    }
}

/// Rows on their way through every kind of queue there is, from one server to the next.
#[tokio::test(start_paused = true)]
async fn rows_that_wait_on_several_servers_in_turn_are_all_in_the_backup() {
    let sim = with_bucket(2, 2);
    add_proxy(&sim, "app.all", "Distributed", "'sim', 'app', 'events', id");
    add_proxy(&sim, "app.more", "Distributed", "'sim', 'app', 'events', id");
    add_proxy(&sim, "app.buffer", "Buffer", "'app', 'events', 1, 600, 600, 1, 1, 1, 1");
    let ways = [
        &[("s1r1", "async"), ("s1r1", "app.all"), ("s2r1", "async"), ("s2r1", "app.events")][..],
        &[
            ("s2r2", "app.buffer"),
            ("s2r2", "app.more"),
            ("s1r1", "async"),
            ("s1r1", "app.all"),
            ("s2r1", "async"),
            ("s2r1", "app.events"),
        ],
        &[("s2r1", "app.all"), ("s1r2", "async"), ("s1r2", "app.events")],
        // This table had no rows when the first servers were asked.
        &[("s2r2", "app.all"), ("s1r2", "app.buffer"), ("s1r2", "app.events")],
    ];
    world(&sim, |world| world.held = ways.iter().zip([5, 6, 7, 8]).map(|(way, rows)| Held::new(way, rows)).collect());
    full(sim.clone()).await.unwrap();
    let backup = entries(&sim).remove(0);
    let saved = |shard: usize| {
        let folder = backup.folder(&backup.shards[shard]);
        let mut rows: Vec<_> =
            world(&sim, |w| w.saved[&folder].tables["app.events"].parts.iter().map(|p| p.rows).collect());
        rows.sort_unstable();
        rows
    };
    assert_eq!((saved(0), saved(1)), (vec![7, 8, 1000, 1000, 1000], vec![5, 6, 1000, 1000, 1000]));
    assert_eq!(backup.notes, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_buffer_with_no_table_behind_it_keeps_its_rows() {
    let sim = with_bucket(1, 2);
    add_proxy(&sim, "app.lone", "Buffer", "'app', '', 1, 600, 600, 1, 1, 1, 1");
    let way = [("s1r2", "app.lone"), ("s1r2", "app.events")];
    world(&sim, |world| world.held = vec![Held::new(&way, 5)]);
    let plan = create(&sim.op_cx(), &place(), "20261224T014327Z-full").await.unwrap();
    assert!(plan.steps[0].title().contains("Buffer") && plan.steps[0].danger() == Danger::Reversible);
    full(sim.clone()).await.unwrap();
    assert_eq!(world(&sim, |world| world.held.len()), 1);
    let backup = entries(&sim).remove(0);
    let note = "rows in Buffer tables on s1r2 that have no table behind them are not in the backup: app.lone";
    assert_eq!(backup.notes, [note]);
}

/// What was lost before the backup is known only then. It is in the entry also when another run ends it.
#[tokio::test(start_paused = true)]
async fn what_the_flush_could_not_do_is_written_into_the_backup() {
    let sim = with_bucket(2, 2);
    add_proxy(&sim, "app.all", "Distributed", "'sim', 'app', 'events', id");
    let ways = [("s1r1", "app.all"), ("s2r1", "app.events")];
    world(&sim, |world| world.held = vec![Held::new(&ways, 5)]);
    set(&sim, "s2r2", "refused-inserts", "3");
    sim.inject(On::next(Call::Query).matching("s1r2 query SELECT database, name, toBool(engine"), Fault::Hangs);
    sim.on_sql("SYSTEM FLUSH DISTRIBUTED ...", |ask, _| Err(ask.sql_error(210, "Connection refused")));
    let run = tokio::spawn(full(sim.clone()));
    until_runs(&sim, |job| job.id.contains(":2:")).await;
    run.abort();
    let first = world(&sim, |world| world.jobs.len());
    full(sim.clone()).await.unwrap();
    assert_eq!((first, world(&sim, |world| world.jobs.len())), (2, 2));
    let notes = entries(&sim)[0].notes.join("\n");
    for part in [
        "s1r2 did not answer before the backup",
        "s1r1 could not pass on the rows of `app`.`all`: ",
        "Connection refused",
        "3 asynchronous insert(s) on s2r2 had been confirmed and could not be written",
    ] {
        assert!(notes.contains(part), "{part} is not in\n{notes}");
    }
    assert_eq!(notes.lines().count(), 3, "{notes}");
}

#[tokio::test(start_paused = true)]
async fn every_shard_is_synced_and_flushed_before_its_backup() {
    let sim = with_bucket(2, 2);
    set(&sim, "s1r1", "patched", "app.events");
    full(sim.clone()).await.unwrap();
    let journal = sim.journal();
    journal.assert_order(&[
        "s2r2 execute SYSTEM FLUSH ASYNC",
        "s1r1 execute SYSTEM SYNC REPLICA",
        "s1r1 execute BACKUP",
    ]);
    journal.assert_order(&["s1r1 execute ALTER TABLE `app`.`events` APPLY PATCHES", "s1r1 execute BACKUP"]);
    journal.assert_before_each("s2r1 execute SYSTEM SYNC REPLICA", "s2r1 execute BACKUP");
    assert_eq!(journal.count("execute BACKUP DATABASE `app`, TABLE system.`functions`, TABLE system.`users` TO"), 2);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_not_behind_comes_first() {
    let sim = with_bucket(2, 2);
    sim.with(|state| {
        state.lag("s1r1", Duration::from_secs(7200), None);
        state.machine_mut("s1r1").clickhouse.users.insert("bob".into(), Login::NoPassword);
    });
    full(sim.clone()).await.unwrap();
    assert_eq!(sim.journal().count("s1r2 execute BACKUP"), 1);
    assert_eq!(assert_backups(&sim), 1);
    assert_eq!(entries(&sim)[0].notes, ["s1r2 made the backup, and only s1r1 has: user bob"]);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_restarts_costs_one_attempt() {
    let sim = with_bucket(2, 2);
    let run = tokio::spawn(full(sim.clone()));
    until_runs(&sim, |job| job.node == "s1r1").await;
    restart(&sim, "s1r1");
    run.await.unwrap().unwrap();
    assert_eq!(entries(&sim)[0].shards.iter().map(|s| s.attempt).collect::<Vec<_>>(), [2, 1]);
}

/// The Keeper that ran beside it is gone too, and the other server has to find another one.
#[tokio::test(start_paused = true)]
async fn a_server_that_has_just_lost_keeper_is_waited_for_when_the_other_dies() {
    for (away, ends_well) in [(20, true), (100, false)] {
        let sim = with_bucket(2, 2);
        let run = tokio::spawn(full(sim.clone()));
        until_runs(&sim, |job| job.node == "s1r1").await;
        let is_readonly = |sim: &SimCluster, readonly: bool| {
            sim.with(|state| {
                for table in state.machine_mut("s1r2").clickhouse.databases.get_mut("app").unwrap().tables.values_mut()
                {
                    table.replica.iter_mut().for_each(|replica| replica.readonly = readonly);
                }
            });
        };
        is_readonly(&sim, true);
        sim.with(|state| state.stop_machine("s1r1"));
        restart(&sim, "s1r1");
        tokio::time::sleep(Duration::from_secs(away)).await;
        is_readonly(&sim, false);
        let ended = run.await.unwrap();
        if ends_well {
            ended.unwrap();
            assert_eq!(entries(&sim)[0].shards.iter().map(|s| s.attempt).collect::<Vec<_>>(), [2, 1]);
        } else {
            assert_eq!(rules(ended), ["no-healthy-replica"]);
        }
    }
}

/// A server has died with rows that its replica has not fetched yet.
#[tokio::test(start_paused = true)]
async fn a_backup_waits_for_a_machine_that_restarts_but_not_for_ever() {
    for comes_back in [true, false] {
        let sim = with_bucket(2, 2);
        sim.with(|state| {
            state.lag("s1r1", Duration::from_secs(7200), Some(Duration::from_secs(9)));
            state.stop_machine("s1r2");
        });
        set(&sim, "s1r1", "gone", "app.events");
        let begun = tokio::time::Instant::now();
        let run = tokio::spawn(full(sim.clone()));
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert!(!run.is_finished());
        if comes_back {
            sim.with(|state| {
                state.start_machine("s1r2");
                state.machine_mut("s1r1").files.remove("/sim/gone");
            });
            run.await.unwrap().unwrap();
            assert_eq!(assert_backups(&sim), 1);
        } else {
            assert_eq!(rules(run.await.unwrap()), ["parts-missing"]);
            assert!(begun.elapsed() < Duration::from_secs(900), "{:?}", begun.elapsed());
            assert_eq!(entries(&sim).len(), 0);
        }
    }
}

/// The bucket is read through another server when the usual one dies in the middle.
#[tokio::test(start_paused = true)]
async fn a_server_that_only_reads_the_bucket_may_die() {
    let sim = with_bucket(2, 1);
    let run = tokio::spawn(full(sim.clone()));
    until_runs(&sim, |job| job.id.contains(":2:")).await;
    sim.inject(
        On::next(Call::Query).matching("s1r1 query SELECT toUInt32OrZero(").times(3),
        Fault::Fails("gone".into()),
    );
    run.await.unwrap().unwrap();
    sim.assert_faults_used();
    assert_eq!(assert_backups(&sim), 1);
}

/// Every server would give it.
#[tokio::test(start_paused = true)]
async fn an_answer_of_the_bucket_is_not_asked_for_again() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    world(&sim, |world| world.uncheckable = Some((name.clone(), 241)));
    sim.clear_journal();
    let error = verify(&sim.op_cx(), &place(), &name, Depth::Objects).await.unwrap_err();
    assert!(matches!(&error, Error::Sql { code: Some(241), .. }), "{error}");
    assert_eq!(sim.journal().count("s1r2 query"), 0);
}

/// Clients may have a limit in their profile that no backup can keep. [`bucket`] checks the statements
/// that use the bucket.
#[tokio::test(start_paused = true)]
async fn a_limit_for_clients_does_not_end_what_comes_before_a_backup() {
    let sim = with_bucket(1, 1);
    add_proxy(&sim, "app.all", "Distributed", "'sim', 'app', 'events', id");
    add_proxy(&sim, "app.buffer", "Buffer", "'app', 'events', 1, 600, 600, 1, 1, 1, 1");
    let ways = ["app.all", "app.buffer"].map(|at| [("s1r1", at), ("s1r1", "app.events")]);
    world(&sim, |world| world.held = ways.iter().map(|way| Held::new(way, 5)).collect());
    set(&sim, "s1r1", "patched", "app.events");
    let statements = [
        "SYSTEM FLUSH ASYNC INSERT QUEUE",
        "SYSTEM FLUSH DISTRIBUTED",
        "OPTIMIZE TABLE",
        "SYSTEM SYNC REPLICA",
        "ALTER TABLE",
    ];
    for statement in statements {
        sim.on_sql(&format!("{statement}..."), |ask, query| {
            if query.settings.get("max_execution_time").is_none_or(|limit| limit != "0") {
                return Err(ask.sql_error(159, "Timeout exceeded"));
            }
            Ok(keephouse_core::sql::Rows::default())
        });
    }
    full(sim.clone()).await.unwrap();
    assert_eq!(entries(&sim)[0].notes, Vec::<String>::new());
    for statement in statements {
        assert!(sim.journal().count(&format!("execute {statement}")) > 0, "{statement}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_backup_is_no_backup_and_the_next_run_does_only_the_rest() {
    let sim = with_bucket(2, 2);
    world(&sim, |world| world.fail = Some("Code: 499. DB::Exception: no space. (S3_ERROR), Stack trace: 1 2 3".into()));
    let error = full(sim.clone()).await.unwrap_err().to_string();
    assert!(error.contains("no space") && !error.contains("Stack trace"), "{error}");
    assert!(list(&sim.op_cx(), &place()).await.unwrap().backups.is_empty());
    tokio::time::sleep(Duration::from_secs(3600)).await;
    full(sim.clone()).await.unwrap();
    assert_eq!(entries(&sim)[0].shards.iter().map(|s| s.attempt).max(), Some(2));
    assert_eq!(world(&sim, |world| world.jobs.len()), 3);
}

/// ClickHouse calls it complete, and one object is not there.
#[tokio::test(start_paused = true)]
async fn the_word_of_the_server_is_not_enough() {
    let sim = with_bucket(2, 2);
    world(&sim, |world| world.forget = true);
    let error = full(sim.clone()).await.unwrap_err().to_string();
    assert!(error.contains("does not have all of it"), "{error}");
    assert!(entries(&sim).is_empty());
    full(sim.clone()).await.unwrap();
    assert_eq!(entries(&sim)[0].shards.iter().map(|s| s.attempt).max(), Some(2));
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_leaves_the_backup_running() {
    let sim = with_bucket(2, 2);
    let stop = StopFlag::default();
    let cx = keephouse_core::plan::OpCx { stop: stop.clone(), ..sim.op_cx() };
    let name = next_name(&cx, &place(), Kind::Full).await.unwrap();
    let plan = create(&cx, &place(), &name).await.unwrap();
    let ctrl_c = async {
        tokio::time::sleep(JOB / 2).await;
        stop.stop();
    };
    let (ended, ()) = tokio::join!(plan.execute(&cx), ctrl_c);
    assert!(matches!(ended, Err(Error::Stopped { .. })), "{ended:?}");
    assert!(world(&sim, |world| world.jobs.iter().all(bucket::Job::runs)));
    full(sim.clone()).await.unwrap();
    assert_eq!(assert_backups(&sim), 1);
}

/// The second run looks at the bucket and at the servers while the jobs of the first one end.
#[tokio::test(start_paused = true)]
async fn a_backup_that_ends_while_a_second_run_looks_is_not_made_again() {
    for questions in 0..40 {
        let sim = with_bucket(2, 1);
        let run = tokio::spawn(full(sim.clone()));
        until_runs(&sim, |job| job.id.contains(":2:")).await;
        run.abort();
        world(&sim, |world| world.end_after(questions));
        full(sim.clone()).await.unwrap();
        assert_eq!(assert_backups(&sim), 1, "after {questions} questions");
    }
}

/// They are looked at in their own ways, and what ClickHouse has not finished is nobody's data.
#[tokio::test(start_paused = true)]
async fn rows_on_their_way_to_another_table_are_not_called_missing() {
    let sim = with_bucket(1, 2);
    sim.with(|state| {
        for (table, engine) in [
            ("app.log", "MergeTree"),
            ("app.out", "Distributed"),
            ("app.fast", "Buffer"),
            ("app._tmp_replace_77_88", "MergeTree"),
        ] {
            state.add_local_table("s1r2", table, 5);
            state.machine_mut("s1r2").clickhouse.table_mut(table).unwrap().engine = engine.into();
        }
    });
    full(sim.clone()).await.unwrap();
    let notes = &entries(&sim)[0].notes;
    let alone = "rows that only s1r2 has are not in the backup: app.log";
    assert!(notes.iter().any(|note| note == alone), "{notes:#?}");
}

#[tokio::test(start_paused = true)]
async fn what_the_backup_lacks_is_written_into_it() {
    let sim = with_bucket(2, 2);
    sim.with(|state| {
        for (node, table) in [("s1r1", "app.log"), ("s1r2", "app.log"), ("s1r2", "app.empty")] {
            state.add_local_table(node, table, if table == "app.empty" { 0 } else { 5 });
        }
        for (node, user) in [("s1r1", "app"), ("s1r2", "app"), ("s1r2", "bob")] {
            state.machine_mut(node).clickhouse.users.insert(user.into(), Login::NoPassword);
        }
        state.machine_mut("s2r2").reachable = false;
        state.machine_mut("s2r1").clickhouse.database("mirror").engine = "PostgreSQL".into();
    });
    set(&sim, "s1r1", "stuck", "app.all");
    set(&sim, "s1r1", "detached-table", "old");
    set(&sim, "s1r1", "detached-parts", "app.log");
    set(&sim, "s2r1", "collection", "");
    full(sim.clone()).await.unwrap();
    let notes = entries(&sim)[0].notes.join("\n");
    for part in [
        "rows that only s1r2 has are not in the backup: app.log",
        "s2r2 did not answer",
        "s1r1 could not pass on rows for other servers: app.all",
        "detached tables on s1r1 are not in the backup: app.old",
        "detached parts on s1r1 are not in the backup: app.log",
        "not in the backup, but on s1r2: table app.empty",
        "s1r1 made the backup, and only s1r2 has: user bob",
        "not in the backup, but on s2r1: named collection keys",
        "ClickHouse saves named collections since 26.11",
        "database mirror is not in the backup, because it only shows a PostgreSQL",
    ] {
        assert!(notes.contains(part), "{part} is not in\n{notes}");
    }
    // Two of them are about the server that did not answer.
    assert_eq!(notes.lines().count(), 11, "{notes}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_was_restarted_may_have_lost_rows() {
    let sim = with_bucket(1, 2);
    let run = tokio::spawn(full(sim.clone()));
    until_runs(&sim, |job| job.node == "s1r1").await;
    sim.with(|state| state.machine_mut("s1r2").server_started_at = tokio::time::Instant::now());
    run.await.unwrap().unwrap();
    let notes = &entries(&sim)[0].notes;
    assert!(notes.len() == 1 && notes[0].contains("s1r2 was started during the backup"), "{notes:?}");
}

/// A server that is only slow goes on with the backup, and one that never comes back does not hold `kh`
/// for ever.
#[tokio::test(start_paused = true)]
async fn a_server_may_be_silent_for_some_minutes() {
    for (minutes, comes_back) in [(8, true), (12, false)] {
        let sim = with_bucket(2, 1);
        let run = tokio::spawn(full(sim.clone()));
        until_runs(&sim, |job| job.node == "s2r1").await;
        let begun = tokio::time::Instant::now();
        sim.with(|state| state.machine_mut("s2r1").reachable = false);
        tokio::time::sleep(Duration::from_secs(minutes * 60)).await;
        assert_eq!(run.is_finished(), !comes_back);
        sim.with(|state| state.machine_mut("s2r1").reachable = true);
        if comes_back {
            run.await.unwrap().unwrap();
        } else {
            assert!(run.await.unwrap().unwrap_err().to_string().contains("s2r1"));
            assert!(begun.elapsed() < Duration::from_secs(780));
            // What it has finished meanwhile counts.
            full(sim.clone()).await.unwrap();
        }
        assert_eq!(assert_backups(&sim), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_old_unfinished_backup_is_not_continued() {
    for (hours, is_continued) in [(23, true), (25, false)] {
        let sim = with_bucket(2, 1);
        world(&sim, |world| world.fail = Some("no space".into()));
        full(sim.clone()).await.unwrap_err();
        let first = world(&sim, |world| world.saved.keys().next().unwrap().split('/').next().unwrap().to_owned());
        tokio::time::sleep(Duration::from_secs(hours * 3600)).await;
        full(sim.clone()).await.unwrap();
        assert_eq!(entries(&sim)[0].name == first, is_continued, "after {hours} hours");
    }
}

/// The clock of a server was wrong when the newest backup was made. Then the name of the next one says more
/// than it holds.
#[tokio::test(start_paused = true)]
async fn a_backup_with_a_name_from_the_future_says_so() {
    let sim = with_bucket(1, 1);
    let begun = next_name(&sim.op_cx(), &place(), Kind::Full).await.unwrap();
    let newest = Backup::new("20991231T000000Z-full", "sim", Kind::Full, jiff::Timestamp::UNIX_EPOCH);
    let entry = serde_json::to_string(&newest).unwrap();
    world(&sim, |world| world.objects.insert(format!("catalogue/{}.json", newest.name), entry));
    full(sim.clone()).await.unwrap();
    let backup = entries(&sim).pop().unwrap();
    assert_eq!(backup.name, "20991231T000001Z-full");
    let [note] = &backup.notes[..] else { panic!("{backup}") };
    let day = begun.split_once('T').unwrap().0;
    assert!(note.contains(&format!("{}-{}-{}T", &day[..4], &day[4..6], &day[6..])), "{note}");
}

/// One shard of it is finished and is so large that no server can check it. Waiting does not help.
#[tokio::test(start_paused = true)]
async fn a_backup_that_cannot_be_checked_does_not_keep_the_next_one_from_being_made() {
    for (code, is_continued) in [(241, false), (159, false), (210, true)] {
        let sim = with_bucket(2, 1);
        world(&sim, |world| world.fail = Some("no space".into()));
        full(sim.clone()).await.unwrap_err();
        let first = world(&sim, |world| world.saved.keys().next().unwrap().split('/').next().unwrap().to_owned());
        world(&sim, |world| world.uncheckable = Some((first.clone(), code)));
        tokio::time::sleep(Duration::from_secs(60)).await;
        let next = next_name(&sim.op_cx(), &place(), Kind::Full).await.unwrap();
        assert_eq!(next == first, is_continued, "{code}");
        if !is_continued {
            full(sim.clone()).await.unwrap();
            assert_eq!(entries(&sim)[0].name, next);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_backup_without_one_of_the_shards_is_refused() {
    let sim = with_bucket(2, 1);
    full(sim.clone()).await.unwrap();
    let shard = |host| format!("<shard><replica><host>{host}</host></replica></shard>");
    let lists = format!("<remote_servers><sim>{}{}</sim></remote_servers>", shard("s1r1.sim"), shard("s2r1.sim"));
    sim.with(|state| {
        let file = keephouse_testkit::state::File { contents: lists.into(), mode: 0o644, owner: "root:root".into() };
        let path = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";
        state.machine_mut("s1r1").files.insert(path.into(), file);
        state.terminate_machine("s2r1");
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(rules(full(sim.clone()).await), ["shard-missing"]);
    assert_eq!(entries(&sim).len(), 1);
}

/// The bucket has a folder for each cluster, and nobody deletes in that of another one.
#[tokio::test(start_paused = true)]
async fn the_place_of_another_cluster_is_only_read() {
    let sim = with_bucket(2, 1);
    let cx = sim.op_cx();
    let other = Place::new("s3://bucket/x", Some("eu-west-1"), &ClusterName::new("other")).unwrap();
    let name = "20261224T014327Z-full";
    let ended = [
        next_name(&cx, &other, Kind::Full).await.err(),
        create(&cx, &other, name).await.err(),
        prune(&cx, &other, NonZeroU32::MIN).await.err(),
    ];
    for error in ended {
        assert!(matches!(&error, Some(Error::Config(why)) if why.contains("is not where cluster `sim`")), "{error:?}");
    }
    assert_eq!(sim.journal().count("s3("), 0);
}

#[tokio::test(start_paused = true)]
async fn a_backup_is_refused_when_nobody_can_make_a_true_one() {
    let sim = with_bucket(2, 2);
    sim.with(|state| {
        state.stop_machine("s2r1");
        state.machine_mut("s2r2").clickhouse.version = "25.8.1.1".into();
    });
    assert_eq!(rules(full(sim.clone()).await), ["no-healthy-replica"]);
    assert_eq!(rules(back_up(sim.clone(), Kind::Incremental).await), ["no-base"]);
    assert!(world(&sim, |world| world.objects.is_empty()));

    let sim = with_bucket(2, 2);
    set(&sim, "s1r1", "mutation", "f failed");
    assert_eq!(rules(full(sim.clone()).await), ["mutation-unfinished"]);
    assert!(world(&sim, |world| world.jobs.iter().all(|job| job.node == "s2r1")));
}

/// A full backup, two more parts on shard 1, and an incremental one.
async fn with_two_backups(shards: u32, replicas: u32) -> (SimCluster, String, String) {
    let sim = with_bucket(shards, replicas);
    full(sim.clone()).await.unwrap();
    sim.with(|state| {
        state.insert("s1r1", "app.events", 7);
        state.insert("s1r1", "app.events", 8);
    });
    tokio::time::sleep(Duration::from_secs(3600)).await;
    back_up(sim.clone(), Kind::Incremental).await.unwrap();
    let names: Vec<_> = entries(&sim).into_iter().map(|b| b.name).collect();
    let [first, second] = <[String; 2]>::try_from(names).unwrap();
    (sim, first, second)
}

#[tokio::test(start_paused = true)]
async fn an_incremental_backup_is_built_on_the_newest_full_one() {
    let (sim, first, second) = with_two_backups(2, 2).await;
    let backup = entries(&sim).pop().unwrap();
    assert_eq!((backup.kind, backup.base.as_deref()), (Kind::Incremental, Some(first.as_str())));
    assert!(backup.stored_bytes() < entries(&sim)[0].stored_bytes(), "{backup}");
    assert_eq!(world(&sim, |w| w.saved[&format!("{second}/1/1")].tables["app.events"].parts.len()), 5);

    // Never on another incremental one.
    tokio::time::sleep(Duration::from_secs(3600)).await;
    back_up(sim.clone(), Kind::Incremental).await.unwrap();
    assert_eq!(entries(&sim).pop().unwrap().base, Some(first));
}

#[tokio::test(start_paused = true)]
async fn an_incremental_backup_that_was_begun_keeps_its_base() {
    let sim = with_bucket(2, 2);
    full(sim.clone()).await.unwrap();
    let first = entries(&sim)[0].name.clone();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let name = next_name(&sim.op_cx(), &place(), Kind::Incremental).await.unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    full(sim.clone()).await.unwrap();
    create(&sim.op_cx(), &place(), &name).await.unwrap().execute(&sim.op_cx()).await.unwrap();
    assert_eq!(list(&sim.op_cx(), &place()).await.unwrap().get(&name).unwrap().base, Some(first));
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_was_built_on_another_base_is_done_again() {
    let sim = with_bucket(2, 1);
    full(sim.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    world(&sim, |world| world.fail = Some("no space".into()));
    back_up(sim.clone(), Kind::Incremental).await.unwrap_err();
    world(&sim, |world| {
        for (folder, saved) in world.saved.iter_mut().filter(|(folder, _)| folder.contains("incremental")) {
            assert!(!saved.base_uuid.is_empty(), "{folder}");
            saved.base_uuid = "another".into();
        }
    });
    back_up(sim.clone(), Kind::Incremental).await.unwrap();
    let backup = entries(&sim).pop().unwrap();
    assert_eq!(backup.shards.iter().map(|s| s.attempt).collect::<Vec<_>>(), [2, 2]);
    assert!(verify(&sim.op_cx(), &place(), &backup.name, Depth::Objects).await.unwrap().is_sound());
}

/// Each folder and each entry of the catalogue is whole. They only do not belong together.
#[tokio::test(start_paused = true)]
async fn a_backup_over_another_base_is_not_sound() {
    let (sim, first, second) = with_two_backups(1, 1).await;
    let problems = async |name: &str| {
        let report = verify(&sim.op_cx(), &place(), name, Depth::Objects).await.unwrap();
        assert_eq!(report.is_sound(), report.problems.is_empty());
        report.problems.join("; ")
    };
    assert_eq!(problems(&second).await, "");

    // The catalogue tells of another base with this name.
    let entry = format!("catalogue/{first}.json");
    let was = world(&sim, |world| world.objects[&entry].clone());
    let mut other = entries(&sim).remove(0);
    other.shards[0].uuid = "another".into();
    world(&sim, |world| world.objects.insert(entry.clone(), serde_json::to_string(&other).unwrap()));
    let found = problems(&second).await;
    assert!(found.contains(&format!("is built on another backup than {first}")), "{found}");
    assert!(put_back(sim.clone(), second.clone(), Wanted::default()).await.is_err());

    // Or the folder has another backup than the catalogue says.
    world(&sim, |world| world.objects.insert(entry, was));
    assert_eq!(problems(&second).await, "");
    world(&sim, |world| {
        let saved = world.saved.iter_mut().find(|(folder, _)| folder.starts_with(&second)).unwrap().1;
        saved.uuid = "another".into();
    });
    let found = problems(&second).await;
    assert!(found.contains("it is not the backup that the catalogue describes"), "{found}");
}

/// The base was made before the second shard was added.
#[tokio::test(start_paused = true)]
async fn a_new_shard_gets_a_full_backup_in_an_incremental_one() {
    let sim = with_bucket(2, 1);
    full(sim.clone()).await.unwrap();
    let mut first = entries(&sim).remove(0);
    first.shards.pop();
    let entry = serde_json::to_string(&first).unwrap();
    world(&sim, |world| {
        world.objects.insert(format!("catalogue/{}.json", first.name), entry);
        world.objects.retain(|key, _| !key.starts_with(&format!("{}/2/", first.name)));
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    back_up(sim.clone(), Kind::Incremental).await.unwrap();
    let second = entries(&sim).pop().unwrap();
    let bases: Vec<_> = second.shards.iter().map(|shard| shard.base_uuid.clone()).collect();
    assert_eq!(bases, [Some(first.shards[0].uuid.clone()), None]);
    assert!(verify(&sim.op_cx(), &place(), &second.name, Depth::Contents).await.unwrap().is_sound());

    lose_everything(&sim);
    put_back(sim.clone(), second.name, Wanted::default()).await.unwrap();
    assert_eq!((parts(&sim, "s1r1", "app.events"), parts(&sim, "s2r1", "app.events")), (vec![1000; 3], vec![1000; 3]));
}

/// Damage to the base can come before an incremental backup, and while it is made.
#[tokio::test(start_paused = true)]
async fn nothing_is_built_on_a_damaged_base() {
    for before in [true, false] {
        let (sim, first, _) = with_two_backups(2, 1).await;
        let object = format!("{first}/2/1/data/app/events/all_1_1_0/count.txt");
        let break_it = || world(&sim, |world| world.objects.remove(&object).unwrap());
        tokio::time::sleep(Duration::from_secs(60)).await;
        if before {
            break_it();
            let jobs = world(&sim, |world| world.jobs.len());
            assert_eq!(rules(back_up(sim.clone(), Kind::Incremental).await), ["damaged-base"]);
            assert_eq!(world(&sim, |world| world.jobs.len()), jobs);
        } else {
            let run = tokio::spawn(back_up(sim.clone(), Kind::Incremental));
            until_runs(&sim, |job| job.node == "s2r1").await;
            break_it();
            assert_eq!(rules(run.await.unwrap()), ["damaged-base"]);
        }
        assert_eq!(entries(&sim).len(), 2);
        // A full one does not need it.
        full(sim.clone()).await.unwrap();
        back_up(sim.clone(), Kind::Incremental).await.unwrap();
        assert_eq!(entries(&sim).len(), 4);
    }
}

/// Every table is gone from every server.
fn lose_everything(sim: &SimCluster) {
    sim.with(|state| {
        for machine in &mut state.machines {
            machine.clickhouse.databases.clear();
            machine.files.remove("/sim/users");
        }
        state.keeper.replicas.clear();
    });
}

fn parts(sim: &SimCluster, node: &str, table: &str) -> Vec<u64> {
    sim.with(|state| {
        let mut rows: Vec<_> = state.machine(node).table(table).unwrap().parts.iter().map(|p| p.rows).collect();
        rows.sort_unstable();
        rows
    })
}

fn assert_restored(sim: &SimCluster) {
    for node in sim.with(|state| servers(state)) {
        let rows = if node.starts_with("s1") { &[7, 8, 1000, 1000, 1000][..] } else { &[1000; 3] };
        assert_eq!(parts(sim, &node, "app.events"), rows, "{node}");
        assert_eq!(get(sim, &node, "users").as_deref(), Some("yes"), "{node}");
    }
    let tags =
        sim.with(|state| state.machines.iter().filter_map(|m| m.node().operation).filter(|id| !id.is_empty()).count());
    assert_eq!(tags, 0, "a machine is still marked");
}

#[tokio::test(start_paused = true)]
async fn a_restore_brings_everything_back_once() {
    let (sim, _, second) = with_two_backups(2, 2).await;
    lose_everything(&sim);
    sim.clear_journal();
    put_back(sim.clone(), second, Wanted::default()).await.unwrap();
    assert_restored(&sim);
    sim.journal().assert_order(&[
        "s1r2 execute RESTORE TABLE `system`.`users`",
        ":restore-tables:1:1",
        "s1r2 execute CREATE TABLE",
        "s2r2 execute SYSTEM RELOAD USERS",
        ":restore-rows:1:1",
    ]);
}

/// Builds cannot wait in [`crash_everywhere`], so the backups are made beforehand and copied.
fn copy_of(sim: &SimCluster) -> impl Fn() -> SimCluster + use<> {
    let (objects, saved) = world(sim, |world| (world.objects.clone(), world.saved.clone()));
    let servers = sim.with(|state| servers(state));
    let shards = servers.iter().filter(|name| name.ends_with("r1")).count();
    move || {
        let sim = with_bucket(u32::try_from(shards).unwrap(), u32::try_from(servers.len() / shards).unwrap());
        world(&sim, |world| (world.objects, world.saved) = (objects.clone(), saved.clone()));
        sim
    }
}

/// Once a run has given the lock back it is over, and another one finds its rows. As long as the lock
/// has an owner, the next run goes on with what that one did.
async fn put_back_or_find(sim: SimCluster, name: String) -> Result<()> {
    let is_free = |state: &mut State| {
        state.keeper.keys.get("/keephouse/sim/lock").is_none_or(|key| Lock::read(&key.data) == Lock::Free)
    };
    let is_free = sim.with(is_free);
    match put_back(sim, name, Wanted::default()).await {
        Err(Error::Refused(why)) if is_free && why.iter().all(|refusal| refusal.rule == "table-has-rows") => Ok(()),
        result => result,
    }
}

#[tokio::test(start_paused = true)]
async fn a_restore_survives_a_crash_of_kh_anywhere() {
    let (sim, _, second) = with_two_backups(2, 1).await;
    let copy = copy_of(&sim);
    let build = || {
        let sim = copy();
        lose_everything(&sim);
        sim
    };
    let crashes = crash_everywhere(build, |sim| put_back_or_find(sim, second.clone()), assert_restored).await;
    assert!(crashes > 100, "{crashes}");
}

#[tokio::test(start_paused = true)]
async fn a_restore_that_ends_while_a_second_run_looks_is_not_made_again() {
    let (sim, _, name) = with_two_backups(2, 1).await;
    let copy = copy_of(&sim);
    for questions in 0..60 {
        let sim = copy();
        lose_everything(&sim);
        let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
        until_runs(&sim, |job| job.node == "s2r1" && job.id.contains("restore-rows")).await;
        run.abort();
        world(&sim, |world| world.end_after(questions));
        put_back(sim.clone(), name.clone(), Wanted::default()).await.unwrap();
        assert_restored(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn a_restore_survives_every_lost_reply() {
    let (sim, _, second) = with_two_backups(1, 2).await;
    let copy = copy_of(&sim);
    let build = async || {
        let sim = copy();
        lose_everything(&sim);
        sim
    };
    lose_every_reply(build, |sim| put_back_or_find(sim, second.clone()), assert_restored).await;
}

#[tokio::test(start_paused = true)]
async fn a_restore_never_mixes_with_rows_that_are_there() {
    let (sim, first, second) = with_two_backups(2, 2).await;
    assert_eq!(rules(put_back(sim.clone(), second.clone(), Wanted::default()).await).len(), 4);
    sim.journal().assert_all_answered();
    assert_eq!(sim.journal().count("execute RESTORE"), 0);

    let wanted = Wanted { into_tables_with_rows: true, ..Wanted::default() };
    put_back(sim.clone(), first, wanted).await.unwrap();
    assert_eq!(parts(&sim, "s2r2", "app.events"), [1000; 6]);
}

/// The other replicas fetch the rows after the job has ended.
#[tokio::test(start_paused = true)]
async fn a_restore_ends_when_every_replica_has_the_rows() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    let run = tokio::spawn(put_back(sim.clone(), name, Wanted::default()));
    until_runs(&sim, |job| job.id.contains("restore-rows")).await;
    sim.with(|state| state.lag("s1r2", Duration::from_secs(600), Some(Duration::from_secs(600))));
    tokio::time::sleep(Duration::from_secs(400)).await;
    assert!(world(&sim, |world| world.jobs.iter().all(|job| !job.runs())));
    assert!(!run.is_finished() && parts(&sim, "s1r2", "app.events").len() < 3);
    run.await.unwrap().unwrap();
    assert_eq!(parts(&sim, "s1r2", "app.events"), [1000; 3]);
}

/// Since 26.12 `RESTORE` closes a table in S3 to everybody. And no server shows a password, so another
/// replica gets such a table from the backup too.
#[tokio::test(start_paused = true)]
async fn tables_with_a_password_come_back_on_every_replica_and_can_be_used() {
    let sim = with_bucket(1, 2);
    add_proxy(&sim, "app.files", "S3", "'https://files.s3.amazonaws.com/x', 'id', '[HIDDEN]'");
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    let copy = copy_of(&sim);
    let build = || {
        let sim = copy();
        lose_everything(&sim);
        sim
    };
    let check = |sim: &SimCluster| {
        for node in sim.with(|state| servers(state)) {
            assert!(sim.with(|state| state.machine(&node).table("app.files").is_some()), "{node}");
            assert_eq!((get(sim, &node, "closed"), get(sim, &node, "left-detached")), (None, None), "{node}");
        }
    };
    let sim = build();
    put_back(sim.clone(), name.clone(), Wanted::default()).await.unwrap();
    check(&sim);
    let journal = sim.journal();
    assert_eq!(journal.count("execute DETACH TABLE `app`.`files` SYNC"), 2);
    journal.assert_order(&["s1r2 execute RESTORE TABLE `app`.`files` FROM", "s1r2 execute CREATE TABLE"]);
    for statement in [
        "s1r1 execute DETACH TABLE",
        "s1r1 execute ATTACH TABLE",
        "s1r2 execute CREATE DATABASE",
        "s1r2 execute RESTORE TABLE `app`.`files`",
        "s1r2 execute DETACH TABLE",
        "s1r2 execute ATTACH TABLE",
    ] {
        for fault in [Fault::ReplyLost, Fault::Fails("the connection is gone".into())] {
            let sim = build();
            sim.inject(On::next(Call::Execute).matching(statement), fault);
            // The lost answer to the start of a job does no harm.
            let _ = put_back(sim.clone(), name.clone(), Wanted::default()).await;
            sim.assert_faults_used();
            put_back_or_find(sim.clone(), name.clone()).await.unwrap();
            check(&sim);
        }
    }
}

/// It empties the tables that the refusal names, or, against its advice, those on every shard.
#[tokio::test(start_paused = true)]
async fn a_restore_that_broke_off_is_not_begun_again_over_its_own_rows() {
    for (into_tables_with_rows, on_every_shard) in [(false, false), (false, true), (true, false), (true, true)] {
        let sim = with_bucket(2, 2);
        add_table(&sim, "app.more", "/tables/{shard}/more", 2);
        full(sim.clone()).await.unwrap();
        let first = entries(&sim)[0].name.clone();
        lose_everything(&sim);
        let wanted = Wanted { into_tables_with_rows, ..Wanted::default() };
        let run = tokio::spawn(put_back(sim.clone(), first.clone(), wanted.clone()));
        until_runs(&sim, |job| job.node == "s1r1" && job.id.contains("restore-rows")).await;
        sim.with(|state| state.insert("s1r1", "app.events", 5));
        restart(&sim, "s1r1");
        let error = run.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("restarted during RESTORE"), "{error}");
        let refused = put_back(sim.clone(), first.clone(), wanted.clone()).await;
        let Err(Error::Halted { refusals, .. } | Error::Refused(refusals)) = refused else { panic!("{refused:?}") };
        // The other shard is complete, and nobody is told to empty it.
        let [Refusal { rule, fix: Some(fix), .. }] = &refusals[..] else { panic!("{refusals:?}") };
        assert_eq!(rule, "half-restored");
        assert!(
            fix.contains("TRUNCATE TABLE `app`.`events` on s1r1") && fix.contains("Do not add ON CLUSTER"),
            "{fix}"
        );
        assert_eq!(fix.contains("from before the restore"), into_tables_with_rows, "{fix}");

        sim.with(|state| {
            for node in servers(state).iter().filter(|node| on_every_shard || node.starts_with("s1")) {
                state.machine_mut(node).clickhouse.table_mut("app.events").unwrap().parts.clear();
            }
        });
        put_back(sim.clone(), first, wanted).await.unwrap();
        for node in ["s1r1", "s1r2", "s2r1", "s2r2"] {
            assert_eq!(parts(&sim, node, "app.events"), [1000; 3], "{node}, {on_every_shard}");
            assert_eq!(parts(&sim, node, "app.more"), [1000; 2], "{node}, {on_every_shard}");
        }
    }
}

/// Clients and Kafka tables write as soon as the tables are there. Nothing of the backup is in them
/// then. But a server that was restarted cannot know that.
#[tokio::test(start_paused = true)]
async fn rows_that_arrive_before_those_of_the_backup_stay() {
    for restarts in [false, true] {
        let sim = with_bucket(1, 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        lose_everything(&sim);
        let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
        until_runs(&sim, |job| job.id.contains("restore-tables")).await;
        run.abort();
        tokio::time::sleep(JOB).await;
        assert!(super::job::jobs(&sim.op_cx(), &sim.node("s1r1"), "").await.unwrap().is_empty());
        sim.with(|state| state.insert("s1r1", "app.events", 5));
        if restarts {
            restart(&sim, "s1r1");
        }
        let ended = put_back(sim.clone(), name, Wanted::default()).await;
        if restarts {
            assert_eq!(rules(ended), ["half-restored"]);
        } else {
            ended.unwrap();
            assert_eq!(parts(&sim, "s1r2", "app.events"), [5, 1000, 1000, 1000]);
        }
    }
}

/// They have read the tables when those were empty.
#[tokio::test(start_paused = true)]
async fn refreshable_views_are_computed_anew_when_the_rows_are_there() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    for (node, views) in [("s1r1", "app.events"), ("s1r2", "app.events")] {
        set(&sim, node, "refreshed", views);
    }
    put_back(sim.clone(), name.clone(), Wanted::default()).await.unwrap();
    for node in ["s1r1", "s1r2"] {
        let refresh = format!("{node} execute SYSTEM REFRESH VIEW `app`.`events`");
        sim.journal().assert_order(&[":restore-rows:1:1", &refresh]);
        assert_eq!(sim.journal().count(&refresh), 1);
    }

    // Not one that the backup does not have.
    lose_everything(&sim);
    set(&sim, "s1r1", "refreshed", "app.other");
    set(&sim, "s1r2", "refreshed", "");
    sim.clear_journal();
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    assert_eq!(sim.journal().count("SYSTEM REFRESH VIEW"), 0);
}

#[tokio::test(start_paused = true)]
async fn rows_that_go_away_at_once_are_not_restored_for_ever() {
    let sim = with_bucket(1, 1);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    world(&sim, |world| world.too_old = true);
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    let rows = world(&sim, |world| world.jobs.iter().filter(|job| job.id.contains("restore-rows")).count());
    assert_eq!(rows, 1);
}

#[tokio::test(start_paused = true)]
async fn rows_that_all_shards_share_come_back_once() {
    let sim = with_bucket(3, 2);
    add_table(&sim, "keephouse.migrations", "/keephouse/migrations", 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    put_back(sim.clone(), name.clone(), Wanted::default()).await.unwrap();
    for server in ["s2r1", "s3r1"] {
        let rest = format!("{server} execute RESTORE ALL EXCEPT TABLES `keephouse`.`migrations` FROM");
        assert_eq!(sim.journal().count(&rest), 1);
        assert_eq!(parts(&sim, server, "app.events"), [1000; 3]);
    }
    assert_eq!(parts(&sim, "s1r1", "keephouse.migrations"), [1000; 2]);

    // Alone, there is nothing left to do for the second shard.
    lose_everything(&sim);
    let wanted = Wanted { tables: vec![("keephouse".into(), "migrations".into())], ..Wanted::default() };
    assert_eq!(rules(put_back(sim.clone(), name.clone(), wanted.clone()).await), ["no-database"; 6]);
    sim.with(|state| state.machines.iter_mut().for_each(|m| drop(m.clickhouse.database("keephouse").engine.clone())));
    put_back(sim.clone(), name, wanted).await.unwrap();
    assert_eq!(parts(&sim, "s1r1", "keephouse.migrations"), [1000; 2]);
    assert!(sim.with(|state| state.machine("s1r1").table("app.events").is_none()));
    assert_eq!(get(&sim, "s1r1", "users"), None);
}

/// The rows of a shared table arrive from the first shard before the second one has begun.
#[tokio::test(start_paused = true)]
async fn shared_rows_are_not_taken_for_a_restore_that_broke_off() {
    let sim = with_bucket(2, 1);
    add_table(&sim, "keephouse.migrations", "/keephouse/migrations", 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
    until_runs(&sim, |job| job.node == "s2r1" && job.id.contains("restore-rows")).await;
    restart(&sim, "s2r1");
    run.await.unwrap().unwrap_err();
    assert_eq!(parts(&sim, "s2r1", "keephouse.migrations"), [1000; 2]);
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    assert_eq!(parts(&sim, "s2r1", "app.events"), [1000; 3]);
    assert_eq!(parts(&sim, "s1r1", "keephouse.migrations"), [1000; 2]);
}

#[tokio::test(start_paused = true)]
async fn a_restore_is_refused_when_backup_and_cluster_do_not_fit() {
    let (sim, first, second) = with_two_backups(2, 2).await;
    lose_everything(&sim);
    let default = Wanted::default;
    let restored = |name: &str, wanted| put_back(sim.clone(), name.to_owned(), wanted);

    let wanted = Wanted { tables: vec![("app".into(), "gone".into())], ..default() };
    assert_eq!(rules(restored(&second, wanted).await), ["not-in-backup"]);

    // The base is damaged, not the backup itself.
    let key = format!("{first}/2/1/data/app/events/all_1_1_0/count.txt");
    let object = world(&sim, |world| world.objects.remove(&key)).unwrap();
    assert_eq!(rules(restored(&second, default()).await), ["damaged-backup"]);
    world(&sim, |world| world.objects.insert(key, object));

    sim.with(|state| state.machine_mut("s2r2").clickhouse.version = "26.3.84.3".into());
    assert_eq!(rules(restored(&second, default()).await), ["older-server"]);

    let mut other = entries(&sim).remove(0);
    other.shards.pop();
    let entry = serde_json::to_string(&other).unwrap();
    world(&sim, |world| world.objects.insert(format!("catalogue/{first}.json"), entry));
    assert_eq!(rules(restored(&first, default()).await), ["shards-differ"]);
    assert!(matches!(restored("nothing", default()).await, Err(Error::NotFound(_))));
    assert_eq!(world(&sim, |world| world.jobs.iter().filter(|job| job.statement.starts_with("RESTORE")).count()), 0);
}

#[tokio::test(start_paused = true)]
async fn verify_finds_what_is_broken_and_says_what_it_did_not_look_at() {
    let (sim, first, second) = with_two_backups(2, 2).await;
    let check = async |depth| verify(&sim.op_cx(), &place(), &second, depth).await.unwrap();
    let report = check(Depth::Objects).await;
    assert!(report.is_sound(), "{report}");
    assert!(report.to_string().contains("Whether the objects have the right bytes"), "{report}");
    assert_eq!(sim.journal().count("read a table"), 0);

    let report = check(Depth::Contents).await;
    assert!(report.is_sound() && report.read == 2, "{report}");
    assert_eq!(report.not_read, ["system.users of shard 1", "system.users of shard 2"]);

    // Parts that ClickHouse cannot load are left out without a word.
    for (said, problem) in
        [("sound 4\nend 0\n", "1 of 5 parts"), ("broken all_1_1_0: bad\nsound 5\nend 0\n", "all_1_1_0: bad")]
    {
        world(&sim, |world| world.unsound.insert("app.events".into(), said.into()));
        let report = check(Depth::Contents).await;
        assert!(!report.is_sound() && report.to_string().contains(problem), "{report}");
        assert!(report.proves().is_empty());
    }
    world(&sim, |world| world.unsound.insert("app.events".into(), "sound 4\n".into()));
    assert!(verify(&sim.op_cx(), &place(), &second, Depth::Contents).await.is_err(), "it did not finish");

    // Damage to the base breaks what is built on it.
    let part = format!("{first}/1/1/data/app/events/all_0_0_0/count.txt");
    world(&sim, |world| world.objects.insert(part, "short".into()));
    let report = check(Depth::Objects).await;
    assert_eq!(report.problems.len(), 1, "{report}");
    assert!(report.problems[0].contains("wrong size"), "{report}");

    world(&sim, |world| world.objects.remove(&format!("{second}/2/1/.backup")));
    world(&sim, |world| world.objects.remove(&format!("catalogue/{first}.json")));
    let report = check(Depth::Contents).await;
    assert_eq!(report.problems.len(), 2, "{report}");
}

/// ClickHouse reads the base of a copied backup where it was before.
#[tokio::test(start_paused = true)]
async fn verify_reads_the_base_that_is_here_and_not_only_the_one_that_clickhouse_uses() {
    let (sim, first, second) = with_two_backups(1, 1).await;
    let check = async || verify(&sim.op_cx(), &place(), &second, Depth::Contents).await.unwrap();
    world(&sim, |world| {
        world.unsound.insert(format!("{first}/1/1 app.events"), "broken all_1_1_0: bad\nsound 2\nend 0\n".into());
    });
    // Usually ClickHouse reads it as a part of the incremental backup.
    let report = check().await;
    assert!(report.is_sound() && report.read == 1 && !report.to_string().contains("fit together"), "{report}");

    let old = "S3('https://old.s3.amazonaws.com/x')";
    world(&sim, |world| world.saved.get_mut(&format!("{second}/1/1")).unwrap().old_base = Some(old.into()));
    let report = check().await;
    assert!(!report.is_sound() && report.problems[0].contains(&format!("of {first}: 1 of 3 parts")), "{report}");
    world(&sim, |world| world.unsound.clear());
    let report = check().await;
    assert!(report.is_sound() && report.read == 2, "{report}");
    assert!(report.does_not_prove().iter().any(|gap| gap.contains("fit together") && gap.contains(old)), "{report}");
}

/// Two full backups with an incremental one each, the remains of an old one, and things that others
/// have put there.
async fn with_old_backups() -> SimCluster {
    let (sim, _, _) = with_two_backups(2, 1).await;
    tokio::time::sleep(Duration::from_secs(3600)).await;
    full(sim.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3600)).await;
    back_up(sim.clone(), Kind::Incremental).await.unwrap();
    world(&sim, |world| {
        for key in ["20200101T000000Z-full/1/1/.lock", "20200101T000000Z-full/1/1/data/x", "notes/readme.txt"] {
            world.objects.insert(key.into(), "data".into());
        }
    });
    sim
}

fn folders(sim: &SimCluster) -> Vec<String> {
    let mut names: Vec<_> =
        world(sim, |world| world.objects.keys().map(|key| key.split('/').next().unwrap().to_owned()).collect());
    names.dedup();
    names
}

#[tokio::test(start_paused = true)]
async fn prune_deletes_the_old_chain_and_the_remains_and_nothing_else() {
    let sim = with_old_backups().await;
    let all: Vec<_> = entries(&sim).into_iter().map(|b| b.name).collect();
    let copy = copy_of(&sim);
    let check = |sim: &SimCluster| {
        assert_eq!(entries(sim).into_iter().map(|b| b.name).collect::<Vec<_>>(), all[2..]);
        assert_eq!(folders(sim), [&all[2], &all[3], "catalogue", "notes"]);
        // The incremental one goes before what it is built on.
        let journal = sim.journal();
        if journal.count("delete objects") > 0 && journal.count(&format!("--recursive {}", all[1])) > 0 {
            journal.assert_order(&[&format!("--recursive {}", all[1]), &format!("--recursive {}", all[0])]);
        }
    };
    let crashes = crash_everywhere(&copy, |sim| clean(sim, 1), check).await;
    assert!(crashes > 100, "{crashes}");
    lose_every_reply(async || copy(), |sim| clean(sim, 1), check).await;

    let sim = copy();
    clean(sim.clone(), 2).await.unwrap();
    assert_eq!(entries(&sim).len(), 4);
    assert_eq!(folders(&sim).len(), 6, "only the remains go");
}

#[tokio::test(start_paused = true)]
async fn whoever_has_lost_the_lock_deletes_no_backup() {
    let sim = with_old_backups().await;
    let copy = copy_of(&sim);
    let build = async || {
        let sim = copy();
        let mut plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
        let deletes = |step: &dyn keephouse_core::plan::Step| step.danger() == Danger::Destructive;
        let at = plan.steps.iter().position(|step| deletes(step.as_ref())).unwrap();
        (sim, plan.steps.swap_remove(at))
    };
    crate::testing::happens_only_with_the_lock(build, "delete objects").await;
}

#[tokio::test(start_paused = true)]
async fn prune_leaves_what_it_does_not_understand() {
    let sim = with_old_backups().await;
    let all: Vec<_> = entries(&sim).into_iter().map(|b| b.name).collect();
    let copy = copy_of(&sim);

    // A strange object in the incremental backup keeps it, and so its base.
    let sim = copy();
    world(&sim, |world| world.objects.insert(format!("{}/mine.txt", all[1]), "?".into()));
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    assert!(plan.will_not.iter().any(|line| line.contains("mine.txt")), "{:#?}", plan.will_not);
    clean(sim.clone(), 1).await.unwrap();
    assert_eq!(entries(&sim).len(), 4);

    // Only its entry is gone, and the incremental backup still needs it.
    let sim = copy();
    world(&sim, |world| world.objects.remove(&format!("catalogue/{}.json", all[0])));
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    for name in &all[..2] {
        assert!(plan.will_not.iter().any(|line| line.contains(&format!("Delete {name}: "))), "{:#?}", plan.will_not);
    }
    clean(sim.clone(), 1).await.unwrap();
    assert!(all.iter().all(|name| folders(&sim).contains(name)), "{:?}", folders(&sim));

    // Somebody else has built on the first one.
    let sim = copy();
    world(&sim, |world| {
        let base = format!("{}/2/1", all[0]);
        let uuid = world.saved[&base].uuid.clone();
        world.stranger("manual/1", &uuid);
    });
    clean(sim.clone(), 1).await.unwrap();
    assert_eq!(entries(&sim).into_iter().map(|b| b.name).collect::<Vec<_>>(), [&*all[0], &*all[2], &*all[3]]);

    let sim = copy();
    world(&sim, |world| world.objects.insert("catalogue/20210101T000000Z-full.json".into(), "{\"format\":9}".into()));
    assert_eq!(rules(clean(sim.clone(), 1).await), ["unreadable-entry"]);
    assert_eq!(list(&sim.op_cx(), &place()).await.unwrap().unreadable.len(), 1);

    let sim = copy();
    let before = world(&sim, |world| world.objects.len());
    let begun = tokio::spawn(full(sim.clone()));
    tokio::time::sleep(JOB / 2).await;
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    assert_eq!(rules(plan.execute(&sim.op_cx()).await), ["backup-running"; 2]);
    begun.await.unwrap().unwrap();
    assert!(world(&sim, |world| world.objects.len()) > before);

    let sim = copy();
    sim.with(|state| state.machine_mut("s2r1").clickhouse.version = "25.8.1.1".into());
    assert_eq!(rules(clean(sim.clone(), 1).await), ["old-version"]);
    sim.with(|state| state.machine_mut("s2r1").reachable = false);
    assert_eq!(rules(clean(sim.clone(), 1).await), ["server-unknown"]);
    assert_eq!(entries(&sim).len(), 4);

    // The plan is old: the newest full backup is gone now.
    let sim = copy();
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    world(&sim, |world| world.objects.remove(&format!("catalogue/{}.json", all[2])));
    assert_eq!(rules(plan.execute(&sim.op_cx()).await), ["backup-needed"]);
}

/// The newest full backup is broken, so an older one is all there is.
#[tokio::test(start_paused = true)]
async fn prune_keeps_as_many_backups_that_can_be_restored() {
    let sim = with_old_backups().await;
    let all: Vec<_> = entries(&sim).into_iter().map(|b| b.name).collect();
    let copy = copy_of(&sim);
    let object = |backup: &str| format!("{backup}/2/1/data/app/events/all_1_1_0/count.txt");
    let sim = copy();
    world(&sim, |world| world.objects.remove(&object(&all[2])).unwrap());
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    let line = format!("Delete {}: it is damaged", all[2]);
    assert!(plan.will_not.iter().any(|said| said.contains(&line)), "{:#?}", plan.will_not);
    clean(sim.clone(), 1).await.unwrap();
    assert_eq!(entries(&sim).len(), 4);

    // So are the two newest.
    let sim = copy();
    tokio::time::sleep(Duration::from_secs(60)).await;
    full(sim.clone()).await.unwrap();
    let newest = entries(&sim).pop().unwrap().name;
    world(&sim, |world| [&all[2], &newest].map(|name| world.objects.remove(&object(name)).unwrap()));
    clean(sim.clone(), 1).await.unwrap();
    assert_eq!(entries(&sim).len(), 5);

    // It breaks after the plan was made.
    let sim = copy();
    let plan = prune(&sim.op_cx(), &place(), NonZeroU32::MIN).await.unwrap();
    world(&sim, |world| world.objects.insert(object(&all[2]), "short".into()));
    assert_eq!(rules(plan.execute(&sim.op_cx()).await), ["backup-needed"]);
    assert_eq!(entries(&sim).len(), 4);
}

#[tokio::test(start_paused = true)]
async fn prune_leaves_a_backup_that_can_still_be_finished() {
    let sim = with_bucket(2, 1);
    full(sim.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(600)).await;
    world(&sim, |world| world.fail = Some("no space".into()));
    full(sim.clone()).await.unwrap_err();
    let before = folders(&sim);
    clean(sim.clone(), 1).await.unwrap();
    assert_eq!((folders(&sim), before.len()), (before, 3));
    full(sim.clone()).await.unwrap();
    assert_eq!(world(&sim, |world| world.jobs.len()), 5);
}

#[tokio::test(start_paused = true)]
async fn a_backup_that_was_deleted_is_not_continued() {
    let sim = with_bucket(2, 2);
    full(sim.clone()).await.unwrap();
    let first = entries(&sim)[0].name.clone();
    tokio::time::sleep(Duration::from_secs(600)).await;
    full(sim.clone()).await.unwrap();
    clean(sim.clone(), 1).await.unwrap();
    assert_ne!(next_name(&sim.op_cx(), &place(), Kind::Full).await.unwrap(), first);
}
