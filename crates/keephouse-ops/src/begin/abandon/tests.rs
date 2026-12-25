use keephouse_core::plan::Plan;
use keephouse_core::tags;
use keephouse_testkit::{Call, Kind, SimCluster, crash_everywhere};

use super::super::tests::start;
use super::*;
use crate::steps::{CloseListeners, LeaveTraffic, REOPEN_LABEL, StopService};
use crate::testing::{cluster, cluster_with_keepers, op, rules, run, set};

const LISTS: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

fn s1r1(sim: &SimCluster) -> Target {
    Target::of(&sim.node("s1r1"))
}

/// An operation has marked s1r1, sent its clients away and closed its ports.
fn drain(sim: &SimCluster, mark: Mark) -> Vec<Box<dyn Step>> {
    let target = s1r1(sim);
    vec![
        Box::new(mark),
        Box::new(LeaveTraffic::new(target.clone(), &op())),
        Box::new(CloseListeners::new(target, &op())),
    ]
}

async fn drained() -> SimCluster {
    let sim = cluster();
    run(&sim, drain(&sim, Mark::working(s1r1(&sim), &op()))).await.unwrap();
    sim.clear_journal();
    sim
}

/// The whole command.
async fn give_up(sim: SimCluster) -> Result<Plan> {
    let begun = begin_abandon(sim.op_cx(), "test").await?;
    let plan = match abandon(&begun.cx, &begun.topology, &begun.operation).await {
        Ok(plan) => plan,
        Err(error) => {
            begun.release().await;
            return Err(error);
        }
    };
    begun.execute(&plan).await?;
    Ok(plan)
}

fn stop(sim: &SimCluster, unit: &str) {
    sim.with(|state| state.machine_mut("s1r1").services.insert(unit.into(), false));
}

fn titles(plan: &Plan) -> Vec<String> {
    plan.steps.iter().map(|step| step.title()).collect()
}

fn has_mark(sim: &SimCluster, name: &str) -> bool {
    let node = sim.node(name);
    node.operation.is_some() || node.phase != Phase::Active
}

fn destroys_nothing(sim: &SimCluster) {
    let allowed = [REOPEN_LABEL];
    let bad: Vec<_> = sim.journal().0.into_iter().filter(Call::is_destructive).collect();
    // This one removes a note of its own.
    assert!(bad.iter().all(|call| allowed.contains(&call.text.as_str())), "{bad:?}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_fit_gets_its_clients_back_before_the_mark_goes() {
    let sim = drained().await;
    let plan = give_up(sim.clone()).await.unwrap();
    assert!(!has_mark(&sim, "s1r1") && sim.with(|state| state.machine("s1r1").in_traffic));
    let ports = listeners(&sim, &sim.node("s1r1")).await.unwrap();
    assert_eq!(ports.closed().count(), 0);
    sim.journal().assert_order(&["attach_traffic", "set_tags"]);
    destroys_nothing(&sim);
    let titles = titles(&plan);
    assert_eq!(titles[0], "Open the ports for clients on s1r1 again");
    let last = titles.last().unwrap();
    assert!(last.contains("off s1r1: ClickHouse runs, and its clients come back first"), "{last}");
    assert!(last.ends_with("its Keeper takes part"), "{last}");
    assert_eq!(plan.will_not, [format!("Undo what {} has changed so far, apart from the steps above", op())]);

    // It is over, so there is nothing more to give up.
    assert_eq!(rules(give_up(sim).await.map(drop)), ["nothing-to-abandon"]);
}

/// Killed anywhere and run again, it ends in the same way. Once the mark is gone there is nothing to do.
#[tokio::test(start_paused = true)]
async fn giving_up_survives_a_crash_anywhere() {
    let build = || {
        let sim = cluster();
        sim.with(|state| {
            let machine = state.machine_mut("s1r1");
            machine.tags.extend([(tags::OP_ID.into(), op().to_string()), (tags::OP_PHASE.into(), "retiring".into())]);
            machine.in_traffic = false;
        });
        sim
    };
    let operation = async |sim: SimCluster| match give_up(sim.clone()).await {
        Err(Error::Refused(why)) if why[0].rule == "nothing-to-abandon" && !has_mark(&sim, "s1r1") => {
            // The run that died has the lock. The next command gets it.
            start(&sim, "restart", "s2r1").await?.release().await;
            Ok(())
        }
        ended => ended.map(drop),
    };
    let crashes = crash_everywhere(build, operation, |sim| {
        assert!(!has_mark(sim, "s1r1") && sim.with(|state| state.machine("s1r1").in_traffic));
        destroys_nothing(sim);
    });
    assert!(crashes.await > 40);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_was_to_leave_is_in_the_lists_again() {
    let sim = cluster();
    let mut steps = drain(&sim, Mark::retiring(s1r1(&sim), &op()));
    steps.push(Box::new(UpdateClusterLists::new().without(&sim.node("s1r1").id)));
    run(&sim, steps).await.unwrap();
    let lists_it = |sim: &SimCluster| {
        let file = sim.with(|state| state.machine("s1r2").files[LISTS].contents.clone());
        // The rest of the file names the Keepers.
        String::from_utf8(file).unwrap().split("</remote_servers>").next().unwrap().contains("s1r1.sim")
    };
    assert!(!lists_it(&sim));
    give_up(sim.clone()).await.unwrap();
    assert!(lists_it(&sim) && !has_mark(&sim, "s1r1") && sim.with(|state| state.machine("s1r1").in_traffic));
}

/// The files can break after the ports are closed. The mark stays until the server has its clients again.
#[tokio::test(start_paused = true)]
async fn a_server_whose_ports_stay_closed_keeps_its_mark() {
    let sim = drained().await;
    set(&sim, "s1r1", "reload", "while parsing setting 'max_connections' value");
    let error = give_up(sim.clone()).await.err().unwrap().to_string();
    assert!(error.contains("[ports-closed]") && error.contains("restart ClickHouse there"), "{error}");
    assert!(has_mark(&sim, "s1r1"));
    // A new process has its ports open.
    sim.with(|state| state.machine_mut("s1r1").server_started_at += Duration::from_secs(1));
    give_up(sim.clone()).await.unwrap();
    assert!(!has_mark(&sim, "s1r1") && sim.with(|state| state.machine("s1r1").in_traffic));
}

/// What it cannot put right it names, and it does nothing about it.
#[tokio::test(start_paused = true)]
async fn whatever_is_not_fit_is_named_and_left_as_it_is() {
    type Change = fn(&SimCluster);
    let cases: [(&str, Change, &str, &str); 5] = [
        (
            "stopped",
            |sim| stop(sim, "clickhouse-server"),
            "ClickHouse is stopped and gets no clients",
            "Start ClickHouse on s1r1",
        ),
        (
            "behind",
            |sim| sim.with(|state| state.lag("s1r1", Duration::from_secs(9000), None)),
            "ClickHouse runs and is not fit and gets no clients",
            "Get clients back to s1r1, which is not fit: ",
        ),
        (
            "silent",
            |sim| sim.with(|state| state.machine_mut("s1r1").reachable = false),
            "ClickHouse cannot be asked and gets no clients",
            "Repair the machine of s1r1, which takes no commands: ",
        ),
        ("off", |sim| sim.with(|state| state.stop_machine("s1r1")), "its machine is stop", "Start the machine of s1r1"),
        (
            "another machine",
            |sim| set(sim, "s1r1", "own-id", "i-0004"),
            "ClickHouse runs and is not fit",
            "Get clients back to s1r1",
        ),
    ];
    for (what, change, says, by_hand) in cases {
        let sim = drained().await;
        change(&sim);
        let plan = give_up(sim.clone()).await.unwrap_or_else(|error| panic!("{what}: {error}"));
        let last = titles(&plan).pop().unwrap();
        assert!(last.contains(says), "{what}: {last}");
        assert!(plan.will_not.iter().any(|line| line.starts_with(by_hand)), "{what}: {:#?}", plan.will_not);
        assert!(!has_mark(&sim, "s1r1"), "{what}");
        assert!(!sim.with(|state| state.machine("s1r1").in_traffic), "{what}");
        assert_eq!(sim.journal().count("start clickhouse-server"), 0, "{what}");
        destroys_nothing(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn a_keeper_that_has_left_is_named() {
    let sim = cluster();
    run(&sim, vec![Box::new(Mark::working(s1r1(&sim), &op())), Box::new(crate::steps::RemoveKeeper::new(1))])
        .await
        .unwrap();
    let plan = give_up(sim.clone()).await.unwrap();
    assert!(titles(&plan).pop().unwrap().ends_with("its Keeper is no member any more"));
    assert!(
        plan.will_not.iter().any(|line| line.starts_with("Make s1r1 a Keeper member again")),
        "{:#?}",
        plan.will_not
    );

    let sim = cluster();
    stop(&sim, "clickhouse-keeper");
    run(&sim, vec![Box::new(Mark::working(s1r1(&sim), &op()))]).await.unwrap();
    let plan = give_up(sim.clone()).await.unwrap();
    assert!(titles(&plan).pop().unwrap().ends_with("its Keeper takes no part"));
    assert!(
        plan.will_not.iter().any(|line| line.starts_with("Bring Keeper member 1 on s1r1 back")),
        "{:#?}",
        plan.will_not
    );
}

#[tokio::test(start_paused = true)]
async fn a_half_made_machine_keeps_its_mark() {
    let mark = |sim: &SimCluster, node: &str, phase: &str| {
        let marks = [(tags::OP_ID.into(), op().to_string()), (tags::OP_PHASE.into(), phase.into())];
        sim.with(|state| state.machine_mut(node).tags.extend(marks));
    };
    let sim = cluster();
    mark(&sim, "s1r1", "joining");
    assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["half-made"]);
    assert!(has_mark(&sim, "s1r1"));

    // The others of the operation are let go.
    mark(&sim, "s2r1", "active");
    let plan = give_up(sim.clone()).await.unwrap();
    let line = plan.will_not.iter().find(|line| line.starts_with("Take the mark away where it still means something"));
    let line = line.unwrap();
    assert!(line.contains("s1r1") && line.contains("kh node remove"), "{line}");
    assert!(has_mark(&sim, "s1r1") && !has_mark(&sim, "s2r1"));
    assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["half-made"]);
}

/// Two machines with one name and one set of data must never both count as normal nodes.
#[tokio::test(start_paused = true)]
async fn a_node_whose_place_is_taken_keeps_its_mark() {
    let build = |old_state: &str| {
        let sim = cluster();
        sim.with(|state| {
            let old = state.machine("s1r1").id.to_string();
            let marks = [(tags::OP_ID.into(), op().to_string()), (tags::OP_PHASE.into(), "retiring".into())];
            state.machine_mut("s1r1").tags.extend(marks.clone());
            let new = &mut state.machine_mut("s1r2").tags;
            new.extend(marks);
            new.extend([(tags::OP_REPLACES.into(), old), (tags::OP_PHASE.into(), "joining".into())]);
            match old_state {
                "off" => state.stop_machine("s1r1"),
                "new one is down" => {
                    state.machine_mut("s1r2").services.insert("clickhouse-server".into(), false);
                }
                _ => {}
            }
        });
        sim
    };
    for old_state in ["runs", "off"] {
        let sim = build(old_state);
        assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["being-replaced", "half-made"], "{old_state}");
        assert!(has_mark(&sim, "s1r1"));
        destroys_nothing(&sim);
    }
    // ClickHouse has never run on the new machine, so the old one is still the node, and its name leads to it.
    let sim = build("new one is down");
    let (old, new) = (sim.node("s1r1").id, sim.node("s1r2").id);
    sim.with(|state| drop(state.names.insert("s1r1.sim".into(), new)));
    let plan = give_up(sim.clone()).await.unwrap();
    assert!(titles(&plan)[0].starts_with("Make sure that s1r1.sim leads to s1r1"), "{:#?}", titles(&plan));
    assert!(!has_mark(&sim, "s1r1") && has_mark(&sim, "s1r2"));
    assert_eq!(sim.with(|state| state.names["s1r1.sim"].clone()), old);
}

#[tokio::test(start_paused = true)]
async fn it_waits_for_whoever_holds_the_lock_and_touches_only_known_marks() {
    let sim = drained().await;
    let holder = sim.locked_cx("restart").await.unwrap();
    let hold = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            holder.lease.renew("work").await.unwrap();
        }
    });
    assert!(matches!(give_up(sim.clone()).await, Err(Error::Locked(_))));
    assert!(has_mark(&sim, "s1r1"));
    assert_eq!(sim.journal().0.iter().filter(|call| call.kind == Kind::SetTags).count(), 0);
    hold.abort();

    let sim = cluster();
    assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["nothing-to-abandon"]);
    sim.with(|state| drop(state.machine_mut("s1r1").tags.insert(tags::OP_ID.into(), "terraform".into())));
    assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["unknown-mark"]);
    assert_eq!(sim.node("s1r1").operation.as_deref(), Some("terraform"));
}

/// Each call is about one of them, and says which.
#[tokio::test(start_paused = true)]
async fn two_unfinished_operations_are_given_up_one_after_the_other() {
    let sim = cluster_with_keepers();
    let ids = ["restart:s1r1:0193e4a0000070008000000000000001", "restart:s2r1:0193e4a0000070008000000000000002"];
    sim.with(|state| {
        for (node, id) in ["s1r1", "s2r1"].into_iter().zip(ids) {
            state.machine_mut(node).tags.insert(tags::OP_ID.into(), id.into());
        }
    });
    for (node, id) in ["s1r1", "s2r1"].into_iter().zip(ids) {
        assert!(has_mark(&sim, node));
        let preview = preview_abandon(&sim.op_cx()).await.unwrap();
        assert_eq!((preview.operation.as_str(), preview.resumed), (id, false));
        assert_eq!(give_up(sim.clone()).await.unwrap().operation, format!("give up {id}"));
        assert!(!has_mark(&sim, node));
    }
    assert_eq!(rules(preview_abandon(&sim.op_cx()).await.map(drop)), ["nothing-to-abandon"]);
}

/// The command that was given up begins anew, and does not take over what the old one did.
#[tokio::test(start_paused = true)]
async fn the_same_command_is_a_new_one_afterwards() {
    let sim = drained().await;
    run(&sim, vec![Box::new(StopService::new(s1r1(&sim), Service::Server, &op()))]).await.unwrap();
    give_up(sim.clone()).await.unwrap();
    let found = super::super::preview(&sim.op_cx(), op().kind(), op().subject()).await.unwrap();
    assert!(!found.resumed && found.operation != op());
}
