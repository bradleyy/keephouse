//! The same restore a second time, after something that nobody expects in between.

use keephouse_core::plan::StepState;

use super::*;

fn restores(sim: &SimCluster) -> usize {
    sim.journal().count("execute RESTORE")
}

/// Nobody sees the rows of such a table, and `RESTORE` fails. Whoever attaches it then and runs the command again must
/// not get the rows of the backup on top.
#[tokio::test(start_paused = true)]
async fn a_table_that_was_detached_is_not_filled_twice() {
    let only_events = Wanted { tables: vec![("app".into(), "events".into())], ..Wanted::default() };
    for (wanted, stays) in [(Wanted::default(), false), (only_events, true)] {
        let sim = with_bucket(1, 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        let mut kept = Vec::new();
        for node in ["s1r1", "s1r2"] {
            let table = sim.with(|s| s.machine_mut(node).clickhouse.database("app").tables.remove("events").unwrap());
            kept.push((node, table));
            set(&sim, node, "left-detached", "app.events");
            if stays {
                set(&sim, node, "stays-detached", "yes");
            }
        }
        let refused = put_back(sim.clone(), name.clone(), wanted.clone()).await;
        let error = refused.as_ref().unwrap_err().to_string();
        assert!(error.contains("app.events is detached on s1r2"), "{error}");
        assert_eq!(rules(refused), ["table-detached"; 2]);
        // Nor does it help to say that rows may be added to it.
        let into = Wanted { into_tables_with_rows: true, ..wanted.clone() };
        assert_eq!(rules(put_back(sim.clone(), name.clone(), into).await), ["table-detached"; 2]);

        for (node, table) in kept {
            sim.with(|s| {
                s.machine_mut(node).files.remove("/sim/left-detached");
                s.machine_mut(node).clickhouse.database("app").tables.insert("events".into(), table);
            });
        }
        assert_eq!(rules(put_back(sim.clone(), name, wanted).await), ["table-has-rows"; 2]);
        assert_eq!(restores(&sim), 0);
        assert_eq!(parts(&sim, "s1r1", "app.events"), [1000; 3]);
    }
}

/// Only the users were there when the first run ended, or it could not make the tables. Then the application made its own.
#[tokio::test(start_paused = true)]
async fn tables_that_the_restore_has_not_made_are_asked_about_by_the_second_run_too() {
    for (last, fails) in [("restore-users", None), ("restore-tables", Some("Code: 999. Keeper is away".to_owned()))] {
        let sim = with_bucket(1, 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        lose_everything(&sim);
        let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
        until_runs(&sim, |job| job.id.contains(last)).await;
        run.abort();
        world(&sim, |world| world.fail = fails);
        tokio::time::sleep(JOB).await;
        add_table(&sim, "app.events", "/tables/{shard}/events", 4);
        let again = put_back(sim.clone(), name.clone(), Wanted::default()).await;
        assert_eq!(rules(again), ["table-has-rows"; 2], "after {last}");
        assert_eq!(parts(&sim, "s1r1", "app.events"), [1000; 4]);

        let wanted = Wanted { into_tables_with_rows: true, ..Wanted::default() };
        put_back(sim.clone(), name, wanted).await.unwrap();
        assert_eq!(parts(&sim, "s1r1", "app.events"), [1000; 7]);
    }
}

/// A table that was there before the restore, and empty, gets rows while the others are made.
#[tokio::test(start_paused = true)]
async fn only_tables_that_the_restore_has_made_may_have_got_rows_meanwhile() {
    for knows in [true, false] {
        let sim = with_bucket(1, 2);
        add_table(&sim, "app.more", "/tables/{shard}/more", 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        lose_everything(&sim);
        add_table(&sim, "app.events", "/tables/{shard}/events", 0);
        let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
        until_runs(&sim, |job| job.id.contains("restore-tables")).await;
        tokio::time::sleep(JOB / 2).await;
        sim.with(|state| state.insert("s1r1", "app.events", 5));
        run.abort();
        tokio::time::sleep(JOB).await;
        assert!(super::super::job::jobs(&sim.op_cx(), &sim.node("s1r1"), "").await.unwrap().is_empty());
        sim.with(|state| state.insert("s1r1", "app.more", 6));
        if !knows {
            sim.with(|s| s.machine_mut("s1r1").files.remove("/run/keephouse/restore.tables-before").unwrap());
        }
        let again = put_back(sim.clone(), name.clone(), Wanted::default()).await;
        let error = again.as_ref().unwrap_err().to_string();
        if knows {
            assert_eq!(rules(again), ["table-has-rows"]);
            assert!(error.contains("app.events was there before the restore, and has rows on s1r1"), "{error}");
        } else {
            assert_eq!(rules(again), ["table-has-rows"; 2]);
            assert!(error.contains("app.more may have been there before the restore"), "{error}");
        }
        let rows = world(&sim, |world| world.jobs.iter().filter(|job| job.id.contains("restore-rows")).count());
        assert_eq!(rows, 0);
        let wanted = Wanted { into_tables_with_rows: true, ..Wanted::default() };
        put_back(sim.clone(), name, wanted).await.unwrap();
        assert_eq!(parts(&sim, "s1r2", "app.events"), [5, 1000, 1000, 1000]);
        assert_eq!(parts(&sim, "s1r2", "app.more"), [6, 1000, 1000]);
    }
}

/// The server that reads the backup has all parts in its table, and is off before its peers have fetched one.
#[tokio::test(start_paused = true)]
async fn nobody_goes_on_with_another_server_while_the_first_one_is_off() {
    let sim = with_bucket(1, 3);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
    until_runs(&sim, |job| job.node == "s1r1" && job.id.contains("restore-rows")).await;
    let lag = |delay: u64, drains: Option<Duration>| {
        for peer in ["s1r2", "s1r3"] {
            sim.with(|state| state.lag(peer, Duration::from_secs(delay), drains));
        }
    };
    // The parts are large, so the peers need an hour.
    lag(3600, None);
    tokio::time::sleep(JOB + Duration::from_secs(5)).await;
    run.abort();
    assert_eq!(
        (parts(&sim, "s1r1", "app.events").len(), parts(&sim, "s1r2", "app.events").len()),
        (3, 0),
        "it has them alone"
    );
    sim.with(|state| state.stop_machine("s1r1"));
    tokio::time::sleep(Duration::from_secs(120)).await;
    let before = restores(&sim);
    for into_tables_with_rows in [false, true] {
        let wanted = Wanted { into_tables_with_rows, ..Wanted::default() };
        let again = put_back(sim.clone(), name.clone(), wanted).await;
        let Err(Error::Refused(refusals)) = &again else { panic!("{again:?}") };
        assert!(refusals[0].to_string().contains("s1r1 is part of this restore"), "{refusals:?}");
        assert_eq!(rules(again), ["server-away"]);
    }
    assert_eq!(restores(&sim), before);

    sim.with(|state| state.start_machine("s1r1"));
    tokio::time::sleep(Duration::from_secs(300)).await;
    lag(1, Some(Duration::from_secs(1)));
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    for node in ["s1r1", "s1r2", "s1r3"] {
        assert_eq!(parts(&sim, node, "app.events"), [1000; 3], "{node}");
    }
    assert_eq!(restores(&sim), before);
}

/// `system.tables` says that a table is empty while its rows are still on another server.
#[tokio::test(start_paused = true)]
async fn rows_that_a_server_still_has_to_fetch_are_rows() {
    // It has not read the log yet, so its queue is empty. Or the others have merged the part away that it waits for.
    for (is_in_queue, others_have_it) in [(false, true), (true, false)] {
        let sim = with_bucket(1, 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        sim.with(|state| {
            let clear = |state: &mut keephouse_testkit::state::State, node: &str| {
                state.machine_mut(node).clickhouse.table_mut("app.events").unwrap().parts.clear();
            };
            clear(state, "s1r2");
            if !others_have_it {
                clear(state, "s1r1");
            }
            if is_in_queue {
                state.lag("s1r2", Duration::from_secs(5), None);
            }
        });
        let refused = put_back(sim.clone(), name, Wanted::default()).await;
        let error = refused.as_ref().unwrap_err().to_string();
        assert!(error.contains("app.events waits for rows that another replica has on s1r2"), "{error}");
        assert_eq!(rules(refused).len(), 1 + usize::from(others_have_it), "{error}");
        assert_eq!(restores(&sim), 0);
    }
}

/// Clients write into tables that were empty a moment ago. ClickHouse looks once more, and says so.
#[tokio::test(start_paused = true)]
async fn the_check_of_clickhouse_is_only_switched_off_for_tables_that_somebody_has_decided_about() {
    let statement = async |is_there: bool, wanted: Wanted| {
        let sim = with_bucket(1, 2);
        full(sim.clone()).await.unwrap();
        let name = entries(&sim)[0].name.clone();
        lose_everything(&sim);
        if is_there {
            add_table(&sim, "app.events", "/tables/{shard}/events", 0);
        }
        put_back(sim.clone(), name, wanted).await.unwrap();
        let find = |world: &mut super::bucket::World| {
            world.jobs.iter().find(|job| job.id.contains("restore-rows")).unwrap().statement.clone()
        };
        world(&sim, find).contains("allow_non_empty_tables = 1")
    };
    assert!(!statement(true, Wanted::default()).await, "its rows would be mixed with those of the backup");
    assert!(statement(false, Wanted::default()).await, "clients may write as soon as a new table is there");
    assert!(statement(true, Wanted { into_tables_with_rows: true, ..Wanted::default() }).await);
}

/// The rows may be on their way from any server of the shard, not only from the one that would be the first now.
#[tokio::test(start_paused = true)]
async fn a_job_on_any_server_of_the_shard_is_found() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
    until_runs(&sim, |job| job.node == "s1r1" && job.id.contains("restore-rows")).await;
    run.abort();
    // As if another server had been the first one when that run began.
    world(&sim, |world| {
        world.jobs.iter_mut().for_each(|job| {
            let other = if job.node == "s1r1" { "s1r2" } else { "s1r1" };
            job.node = other.into();
        })
    });
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    assert_eq!(parts(&sim, "s1r1", "app.events"), [1000; 3]);
    let rows = world(&sim, |world| world.jobs.iter().filter(|job| job.id.contains("restore-rows")).count());
    assert_eq!(rows, 1);
}

/// A table without Keeper shows no rows, and does not know whether others have some.
#[tokio::test(start_paused = true)]
async fn a_table_that_cannot_ask_keeper_is_not_empty() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    add_table(&sim, "app.events", "/tables/{shard}/events", 0);
    let cx = sim.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let plan = restore(&cx, &topology, &crate::testing::op(), &place(), &name, &Wanted::default()).await.unwrap();
    let check = plan.steps.iter().find(|step| step.id() == "check-empty").unwrap();
    assert_eq!(check.state(&cx).await.unwrap(), StepState::Done);
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|machine| machine.has_role(keephouse_core::Role::Keeper)) {
            machine.services.insert("clickhouse-keeper".into(), false);
        }
    });
    let StepState::Blocked(refusals) = check.state(&cx).await.unwrap() else { panic!("nobody can know that") };
    assert!(refusals[0].reason.contains("cannot ask Keeper whether other replicas have rows"), "{}", refusals[0]);
}

/// Nobody has seen how it ended before it wrote anything, so ClickHouse has the last word about the second one.
#[tokio::test(start_paused = true)]
async fn the_check_of_clickhouse_stays_on_after_a_try_that_failed() {
    let sim = with_bucket(1, 2);
    full(sim.clone()).await.unwrap();
    let name = entries(&sim)[0].name.clone();
    lose_everything(&sim);
    let run = tokio::spawn(put_back(sim.clone(), name.clone(), Wanted::default()));
    until_runs(&sim, |job| job.id.contains("restore-rows")).await;
    world(&sim, |world| world.fail = Some("Code: 499. The bucket does not answer".into()));
    run.await.unwrap().unwrap_err();
    put_back(sim.clone(), name, Wanted::default()).await.unwrap();
    let is_off: Vec<_> = world(&sim, |world| {
        let tries = world.jobs.iter().filter(|job| job.id.contains("restore-rows"));
        tries.map(|job| job.statement.contains("allow_non_empty_tables")).collect()
    });
    assert_eq!(is_off, [true, false]);
}
