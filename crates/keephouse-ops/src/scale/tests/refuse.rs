//! What stops a plan before anything has changed, and what the operator hears.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::*;
use crate::testing::{After, Warnings};

/// The command, and what it warned of.
async fn removed_with_warnings(sim: &SimCluster, node: &str, policy: RemovalPolicy) -> (Result<()>, String) {
    let warnings = Arc::new(Warnings::default());
    let cx = OpCx { events: warnings.clone(), ..sim.op_cx() };
    let result = async {
        let begun = begin_removal(cx, node, "test", &Idle).await?;
        match remove(&begun.cx, &begun.topology, &begun.operation, node, policy).await {
            Ok(removal) => begun.execute(&removal.plan).await,
            Err(error) => {
                begun.release().await;
                Err(error)
            }
        }
    };
    (result.await, warnings.all().join("\n"))
}

fn is_untouched(sim: &SimCluster, node: &str) {
    assert_eq!(sim.node(node).phase, Phase::Active);
    for call in [&format!("{node} set_tags"), "put_file", "detach_traffic", "terminate", "keeper_remove"] {
        assert_eq!(sim.journal().count(call), 0, "{call}\n{}", sim.journal());
    }
}

/// Users, functions and policies as `Inventory` asks for them: the fact `objects` has lines of a kind, a name
/// and a definition.
fn with_objects(sim: &SimCluster) {
    let rows = |ask: &keephouse_testkit::Ask, of: &str| -> Vec<Vec<Value>> {
        let file = ask.machine().files.get("/sim/objects");
        let text = file.map(|f| String::from_utf8(f.contents.clone()).unwrap()).unwrap_or_default();
        let lines = text.lines().map(|line| line.splitn(3, '|').map(ToOwned::to_owned).collect::<Vec<_>>());
        lines.filter(|line| line[0] == of).map(|line| vec![json!(line[1]), json!(line[2])]).collect()
    };
    sim.on_sql("SELECT name, create_query AS definition...", move |ask, _| {
        Ok(Rows { columns: vec!["name".into(), "definition".into()], rows: rows(ask, "function") })
    });
}

const FUNCTION: &str = "function|plus_one|CREATE FUNCTION plus_one AS x -> x + 1";

#[tokio::test(start_paused = true)]
async fn what_somebody_made_on_one_server_only_is_not_destroyed_by_the_way() {
    let build = || {
        let sim = shard_of(3);
        with_objects(&sim);
        set(&sim, "s1r1", "objects", FUNCTION);
        sim
    };
    let sim = build();
    let (refused, _) = removed_with_warnings(&sim, "s1r1", RemovalPolicy::default()).await;
    let error = refused.as_ref().unwrap_err().to_string();
    assert!(error.contains("plus_one") && error.contains("s1r1"), "{error}");
    assert_eq!(rules(refused), ["only-on-node"]);
    is_untouched(&sim, "s1r1");

    let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let (gone, warnings) = removed_with_warnings(&sim, "s1r1", policy).await;
    gone.unwrap();
    assert!(warnings.contains("only s1r1 has these") && warnings.contains("plus_one"), "{warnings}");

    // Another server has it too, but it says something else there.
    for (theirs, is_named) in [(FUNCTION, false), ("function|plus_one|CREATE FUNCTION plus_one AS x -> x + 2", true)] {
        let sim = build();
        for peer in ["s1r2", "s1r3"] {
            set(&sim, peer, "objects", theirs);
        }
        let (gone, warnings) = removed_with_warnings(&sim, "s1r1", RemovalPolicy::default()).await;
        gone.unwrap();
        assert_eq!(warnings.contains("plus_one"), is_named, "{warnings}");
    }
}

/// `ON CLUSTER` is a little faster on one server than on the next.
#[tokio::test(start_paused = true)]
async fn a_function_that_the_others_get_a_moment_later_is_no_reason() {
    let sim = shard_of(3);
    with_objects(&sim);
    set(&sim, "s1r1", "objects", FUNCTION);
    let late = sim.clone();
    let others = async move {
        while late.journal().count("s1r1 query SELECT name, create_query AS definition") == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
        for peer in ["s1r2", "s1r3"] {
            set(&late, peer, "objects", FUNCTION);
        }
    };
    let (result, ()) = tokio::join!(removed(sim.clone(), "s1r1", RemovalPolicy::default()), others);
    result.unwrap();
}

/// Rows that a flush moves are none of the operator's business. Those that no flush moves are.
#[tokio::test(start_paused = true)]
async fn rows_that_nobody_can_send_on_are_found_before_anything_changes() {
    let build = |fact: &str, value: &str| {
        let sim = shard_of(3);
        set(&sim, "s1r1", fact, value);
        sim
    };
    let sim = build("pending", "async .\nbuffer app.b\ndistributed app.d");
    removed(sim, "s1r1", RemovalPolicy::default()).await.unwrap();

    let agreed = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    for (fact, value, rule, named) in [
        ("pending", "dead-end app.lone", "rows-cannot-be-flushed", "app.lone has no table behind it"),
        ("damaged", "app.d", "unreplicated-data", "app.d (2 damaged files that were never sent)"),
    ] {
        let sim = build(fact, value);
        let refused = removed(sim.clone(), "s1r1", RemovalPolicy::default()).await;
        let text = refused.as_ref().unwrap_err().to_string();
        assert!(text.contains(named) && text.contains("--accept-unreplicated-loss"), "{text}");
        assert_eq!(rules(refused), [rule]);
        is_untouched(&sim, "s1r1");
        removed(sim.clone(), "s1r1", agreed).await.unwrap_or_else(|error| panic!("{value}: {error}"));
        assert_eq!(live(&sim), ["k1", "k2", "k3", "s1r2", "s1r3"]);
        assert_eq!(sim.journal().count("OPTIMIZE TABLE"), 0, "that would throw the rows away");
    }
}

#[tokio::test(start_paused = true)]
async fn the_only_server_with_clients_stays() {
    let sim = shard_of(3);
    sim.with(|state| ["s1r2", "s1r3"].map(|name| state.machine_mut(name).in_traffic = false));
    assert_eq!(rules(removed(sim.clone(), "s1r1", RemovalPolicy::default()).await), ["last-in-traffic"]);
    is_untouched(&sim, "s1r1");
    // One without clients can go.
    removed(sim.clone(), "s1r2", RemovalPolicy::default()).await.unwrap();
}

/// `abandon` could not give it back once its ports are closed.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_load_its_files_again_is_not_drained() {
    let sim = shard_of(3);
    set(&sim, "s1r1", "reload", "while parsing setting 'max_connections' value");
    assert_eq!(rules(removed(sim.clone(), "s1r1", RemovalPolicy::default()).await), ["reload-fails"]);
    is_untouched(&sim, "s1r1");
}

/// The peers wait for a part that only the dead node had, and seem further behind every second.
#[tokio::test(start_paused = true)]
async fn a_dead_server_goes_with_the_number_of_parts_that_are_lost() {
    let build = || {
        let sim = shard_of(3);
        sim.with(|state| state.insert("s1r1", "app.events", 7));
        let part = sim.with(|s| s.machine("s1r1").table("app.events").unwrap().parts.last().unwrap().name.clone());
        sim.with(|state| {
            for peer in ["s1r2", "s1r3"] {
                state.lag(peer, Duration::from_secs(3600), None);
            }
        });
        set(&sim, "s1r2", "parts-of-s1r1", &part);
        sim.with(|state| state.stop_machine("s1r1"));
        sim
    };
    let policy =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let sim = build();
    let refused = removed(sim.clone(), "s1r1", policy).await.unwrap_err().to_string();
    assert!(refused.contains("--accept-lost-parts"), "{refused}");
    is_untouched(&sim, "s1r1");
    removed(build(), "s1r1", RemovalPolicy { accept_lost_parts: 1, ..policy }).await.unwrap();
}

/// The operator keeps an own file for the Keeper nodes.
#[tokio::test(start_paused = true)]
async fn a_list_of_keeper_nodes_that_is_not_ours_stops_the_command() {
    let all = |hosts: &[&str]| hosts.iter().map(|host| format!("{host}.sim")).collect::<Vec<_>>().join("\n");
    let tell = |sim: &SimCluster, hosts: &[&str]| {
        for server in ["s1r1", "s1r2"] {
            set(sim, server, "keepers", &all(hosts));
        }
    };
    let sim = ready(SimCluster::shape(1, 2).separate_keepers(4));
    tell(&sim, &["k1", "k2", "k3", "k4"]);
    let error = removed(sim.clone(), "k4", RemovalPolicy::default()).await.unwrap_err();
    let text = error.to_string();
    for part in ["s1r1, s1r2", "still uses the Keeper node k4.sim", "are now: k1.sim, k2.sim, k3.sim"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert!(live(&sim).contains(&"k4".to_owned()), "it stays for as long as somebody counts on it");
    tell(&sim, &["k1", "k2", "k3"]);
    removed(sim.clone(), "k4", RemovalPolicy::default()).await.unwrap();
    assert!(!live(&sim).contains(&"k4".to_owned()));

    // A new one that nobody asks is of no use.
    let error = added_with_lock(sim.clone(), NewRoles::Keeper).await.unwrap_err();
    let text = error.to_string();
    assert!(text.contains("does not know the Keeper node k5.sim"), "{text}");
    assert_eq!(rules(Err(error)), ["keeper-list"]);
    assert_eq!(sim.node("k5").phase, Phase::Joining);
    tell(&sim, &["k1", "k2", "k3", "k5"]);
    added_with_lock(sim.clone(), NewRoles::Keeper).await.unwrap();
    is_in_service(&sim, "k5");
    assert_eq!(live(&sim).len(), 6, "it is the same machine");

    // One name for all of them. Nobody but the operator knows where it leads.
    tell(&sim, &["keeper"]);
    added_with_lock(sim.clone(), NewRoles::Keeper).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn damaged_files_for_the_node_are_named_and_not_waited_for() {
    let sim = shard_of(3);
    set(&sim, "s1r2", "pending", "distributed app.to_it");
    set(&sim, "s1r2", "queued", "shard1_replica1");
    set(&sim, "s1r2", "broken", "2");
    let (result, warnings) = removed_with_warnings(&sim, "s1r1", RemovalPolicy::default()).await;
    result.unwrap();
    assert!(warnings.contains("app.to_it on s1r2 (2)"), "{warnings}");
    assert_eq!(warnings.matches("app.to_it").count(), 1, "{warnings}");
    assert_eq!(sim.journal().count("SYSTEM FLUSH DISTRIBUTED"), 0, "it would never end");
}

/// The operator gives up what the dead node had. What others still hold for it is lost too, and only they know.
#[tokio::test(start_paused = true)]
async fn files_for_a_dead_node_are_named_when_they_are_given_up() {
    let sim = shard_of(3);
    set(&sim, "s1r2", "pending", "distributed app.to_it");
    set(&sim, "s1r2", "queued", "shard1_replica1");
    sim.with(|state| state.stop_machine("s1r1"));
    let policy =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let (result, warnings) = removed_with_warnings(&sim, "s1r1", policy).await;
    result.unwrap();
    assert!(warnings.contains("wait in app.to_it on s1r2 (3 files)"), "{warnings}");
    assert_eq!(warnings.matches("app.to_it").count(), 1, "{warnings}");
}

/// A name that only the server itself uses, for a table that is not finished.
#[tokio::test(start_paused = true)]
async fn an_unfinished_table_is_not_copied() {
    let sim = shard_of(2);
    sim.with(|state| state.add_replicated_table("app._tmp_replace_7bfb2076_vfzc", 2));
    added(sim.clone(), NewRoles::Server { shard: "1".into() }).await.unwrap();
    let has = |name: &str| sim.with(|state| state.machine("s1r3").table(name).is_some());
    assert!(has("app.events") && !has("app._tmp_replace_7bfb2076_vfzc"));
}

/// A statement that was sent before the others listed the new server makes its table late.
#[tokio::test(start_paused = true)]
async fn the_last_copy_waits_for_statements_that_passed_the_node_by() {
    let sim = shard_of(2);
    let world = sim.clone();
    let asked = AtomicUsize::new(0);
    sim.on_sql(crate::steps::PASSED_BY, move |ask, query| {
        assert_eq!((ask.machine().name(), query.params["host"].as_str()), ("s1r3", "s1r3.sim"));
        assert!(ask.state.machine("s1r1").files[LISTS_FILE].contents.windows(8).any(|w| w == b"s1r3.sim"));
        let columns = vec!["entry".into(), "hosts".into()];
        // One for a host that left long ago stays in the queue for days.
        let mut rows = vec![vec![json!("query-0000000003"), json!(["s1r9.sim"])]];
        if asked.fetch_add(1, Relaxed) < 40 {
            rows.push(vec![json!("query-0000000004"), json!(["s1r1.sim", "s1r9.sim"])]);
        } else if ask.state.machine("s1r1").table("app.late").is_none() {
            let new = ask.state.machines.iter().position(|m| m.name() == "s1r3").unwrap();
            let new = ask.state.machines.remove(new);
            ask.state.add_replicated_table("app.late", 2);
            ask.state.machines.push(new);
        }
        Ok(Rows { columns, rows })
    });
    added(sim.clone(), NewRoles::Server { shard: "1".into() }).await.unwrap();
    assert_eq!(world.with(|state| state.machine("s1r3").table("app.late").unwrap().parts.len()), 2);
    came_in_order(&sim, "s1r3");
}

/// The last look at a server can take half an hour, and only then the signal goes out. When the other replica dies in
/// that time, this one is all that the shard has.
#[tokio::test(start_paused = true)]
async fn a_server_stays_up_when_its_last_peer_dies_before_the_signal() {
    let sim = shard_of(2);
    let peer_dies = After::beginning("stop-clickhouse-server:s1r2", &sim, |sim| {
        sim.with(|state| state.stop_machine("s1r1"));
    });
    let cx = OpCx { events: peer_dies.clone(), ..sim.op_cx() };
    let begun = begin_removal(cx, "s1r2", "test", &Idle).await.unwrap();
    let removal = remove(&begun.cx, &begun.topology, &begun.operation, "s1r2", RemovalPolicy::default()).await;
    let ended = begun.execute(&removal.unwrap().plan).await;
    peer_dies.started();
    assert!(sim.with(|state| state.machine("s1r2").runs("clickhouse-server")), "{ended:?}\n{}", sim.journal());
    assert!(rules(ended).contains(&"last-healthy-replica".into()));
    destroyed_nothing(&sim);
}
