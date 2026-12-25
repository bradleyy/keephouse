//! Which ClickHouse a node that is added has.

use std::sync::Arc;

use super::*;
use crate::testing::After;
use crate::version::tests::{
    BEFORE, Images, KEEPER_PIN, NOW, follows_the_pin, has_the_older_one, launched, not_finished,
};

/// Two shards of two servers, and three Keeper nodes.
fn two_shards(versions: &[(&str, &str)]) -> SimCluster {
    let sim = ready(SimCluster::shape(2, 2).separate_keepers(3));
    sim.with(|state| {
        for (node, version) in versions {
            state.machine_mut(node).clickhouse.version = (*version).into();
        }
    });
    sim
}

fn server() -> NewRoles {
    NewRoles::Server { shard: "1".into() }
}

fn both() -> NewRoles {
    NewRoles::Both { shard: "1".into() }
}

async fn added_on(images: &Arc<Images>, roles: &NewRoles) -> Result<()> {
    let begun = begin(images.cx(), ADD, &roles.subject(), "test", &Idle).await?;
    tokio::time::advance(Duration::from_secs(1)).await;
    match add(&begun.cx, &begun.topology, &begun.operation, roles, &user_data).await {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

const OLD_KEEPERS: [(&str, &str); 3] = [("k1", BEFORE), ("k2", BEFORE), ("k3", BEFORE)];

/// The nodes were made with images of the version from before. After `kh upgrade` the Keeper nodes still run that.
#[tokio::test(start_paused = true)]
async fn a_new_node_runs_what_the_nodes_run_that_it_joins() {
    let upgraded = || two_shards(&OLD_KEEPERS);
    let half = || two_shards(&[("s1r2", BEFORE), ("k2", BEFORE)]);
    let other_shard = || two_shards(&[("s2r1", BEFORE), ("s2r2", BEFORE)]);
    let cases: [(&str, SimCluster, NewRoles, &str); 7] = [
        ("all are upgraded", two_shards(&[]), server(), NOW),
        ("the servers are upgraded", upgraded(), server(), NOW),
        ("the servers are upgraded", upgraded(), NewRoles::Keeper, BEFORE),
        ("the servers are upgraded", upgraded(), both(), NOW),
        ("one of each is left", half(), server(), BEFORE),
        ("one of each is left", half(), NewRoles::Keeper, BEFORE),
        ("a shard is left", other_shard(), server(), NOW),
    ];
    for (what, sim, roles, wanted) in cases {
        let images = Arc::new(Images::from_before(&sim));
        added_on(&images, &roles).await.unwrap_or_else(|error| panic!("{what}, {roles:?}: {error}"));
        let new = launched(&sim);
        assert_eq!(sim.with(|s| s.machine(new.id.as_str()).clickhouse.version.clone()), wanted, "{what}, {roles:?}");
        assert_eq!(new.tags["keephouse-op:version"], wanted);
        // What it is told is what it gets.
        let request = sim.with(|s| s.machine(new.id.as_str()).request.clone()).unwrap();
        assert!(request.user_data.contains(&format!("version: \"{wanted}\"")), "{}", request.user_data);
    }
}

/// Such a Keeper must not write snapshots that the others cannot read, and the plan says how to end that.
#[tokio::test(start_paused = true)]
async fn a_keeper_beside_a_server_writes_what_the_others_can_read() {
    let sim = two_shards(&OLD_KEEPERS);
    let plan = planned_add(&sim, &both()).await.unwrap();
    assert!(
        plan.will_not.iter().any(|line| line.contains(&format!("`kh upgrade {NOW} --keeper`"))),
        "{:?}",
        plan.will_not
    );
    added(sim.clone(), both()).await.unwrap();
    sim.journal().assert_order(&[&format!("s1r3 put_file {KEEPER_PIN}"), "keeper_add"]);

    let sim = two_shards(&[("s1r1", BEFORE), ("s1r2", BEFORE)]);
    let refused = planned_add(&sim, &both()).await.map(|_| ());
    let said = format!("{refused:?}");
    assert_eq!(rules(refused), ["mixed-versions"]);
    assert!(said.contains(&format!("`kh upgrade {NOW}`")), "{said}");
}

#[tokio::test(start_paused = true)]
async fn a_new_node_with_another_version_gets_nothing() {
    for (roles, new) in [(server(), "s1r3"), (NewRoles::Keeper, "k4"), (both(), "s1r3")] {
        let sim = two_shards(&[]);
        let events = After::new(format!("launch:{new}").leak(), &sim, has_the_older_one);
        let plan = planned_add(&sim, &roles).await.unwrap();
        let ended = plan.execute(&OpCx { events: events.clone(), ..sim.op_cx() }).await;
        assert_eq!(rules(ended), ["wrong-version"], "{roles:?}");
        events.started();
        for call in ["keeper_add", "CREATE TABLE", "attach_traffic", LISTS_FILE] {
            assert_eq!(sim.journal().count(call), 0, "{roles:?}: {call}\n{}", sim.journal());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_server_follows_the_pin_of_an_unfinished_upgrade() {
    for roles in [server(), both()] {
        let sim = two_shards(&OLD_KEEPERS);
        not_finished(&sim);
        added(sim.clone(), roles).await.unwrap();
        follows_the_pin(&sim);
        sim.journal().assert_order(&["start the new ClickHouse again", "s1r3 execute CREATE TABLE"]);

        let sim = two_shards(&OLD_KEEPERS);
        not_finished(&sim);
        let deaf = |sim: &SimCluster| set(sim, launched(sim).id.as_str(), "deaf", "yes");
        let plan = planned_add(&sim, &server()).await.unwrap();
        let ended = plan.execute(&OpCx { events: After::new("launch:s1r3", &sim, deaf), ..sim.op_cx() }).await;
        assert_eq!(rules(ended), ["pin-not-effective"]);
        assert_eq!(sim.journal().count("CREATE TABLE"), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn without_a_version_nothing_is_launched() {
    let sim = two_shards(&[]);
    sim.inject(On::next(Kind::Query).matching("s1r").always(), Fault::Fails("no answer".into()));
    let images = Arc::new(Images::from_before(&sim));
    assert_eq!(rules(added_on(&images, &server()).await), ["unknown-version"]);
    assert!(images.built.lock().unwrap().is_empty() && sim.journal().count("launch") == 0);
}

/// The peer that decided the version is lost when the command is run again.
#[tokio::test(start_paused = true)]
async fn a_later_run_goes_on_with_the_version_of_the_first() {
    let build = || two_shards(&[("s1r2", BEFORE)]);
    let run = async |sim: SimCluster| {
        added_on(&Arc::new(Images { sim, built: std::sync::Mutex::default() }), &server()).await
    };
    let whole = build();
    Images::from_before(&whole);
    run(whole.clone()).await.unwrap();
    let launch = whole.journal().0.iter().position(|call| call.kind == Kind::Launch).unwrap() + 1;
    let sim = build();
    Images::from_before(&sim);
    assert!(sim.run_until(CrashPoint::After(launch + 1), run).await.is_none());
    sim.with(|state| state.terminate_machine("s1r2"));
    run(sim.clone()).await.unwrap();
    assert_eq!(sim.with(|state| state.machine("s1r3").clickhouse.version.clone()), BEFORE);
}

/// Killed between the image and the launch, or right after the launch.
#[tokio::test(start_paused = true)]
async fn a_second_run_builds_no_second_image_and_launches_no_second_machine() {
    let count = |sim: &SimCluster| sim.with(|s| s.machines.iter().filter(|m| m.request.is_some()).count());
    let images = Arc::new(Images::from_before(&two_shards(&[])));
    added_on(&images, &server()).await.unwrap();
    let launch = images.sim.journal().0.iter().position(|call| call.kind == Kind::Launch).unwrap() + 1;
    for point in [CrashPoint::Before(launch), CrashPoint::After(launch)] {
        let sim = two_shards(&[]);
        let first = Images::from_before(&sim);
        // The provider keeps what the first run has built.
        let provider = std::sync::Mutex::new(None);
        let ended = sim.run_until(point, async |caller| {
            let images = Arc::new(first.seen_by(&caller));
            *provider.lock().unwrap() = Some(images.clone());
            added_on(&images, &server()).await
        });
        assert!(ended.await.is_none(), "it did not die");
        let built = provider.into_inner().unwrap().unwrap();
        assert_eq!(count(&sim), usize::from(matches!(point, CrashPoint::After(_))));
        assert_eq!(*built.built.lock().unwrap(), [format!("node:{NOW}")], "it died too early");
        let images = Arc::new(built.seen_by(&sim));
        added_on(&images, &server()).await.unwrap();
        assert_eq!(count(&sim), 1, "{point:?}");
        assert_eq!(*images.built.lock().unwrap(), [format!("node:{NOW}")]);
    }
}
