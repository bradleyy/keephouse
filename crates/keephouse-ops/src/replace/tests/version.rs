//! Which ClickHouse the new machine has, and that nothing is given up for one that has another.

use super::trouble::old_serves;
use super::*;
use crate::roll::pin::PIN_PATH;
use crate::version::tests::{
    BEFORE, Images, KEEPER_PIN, NOW, follows_the_pin, has_the_older_one, launched, not_finished, pin_new_keepers,
};

/// Every way, the name of the new node, and what the way counts on: the disk, both servers, or neither.
const WAYS: [(Build, &str, &str); 4] = [
    (network_disks, "s1r1", "s1r1"),
    (local_disks, "s1r1", "s1r4"),
    (lost_replica, "s1r1", "s1r4"),
    (keepers, "k1", "k4"),
];

fn keepers() -> SimCluster {
    ready(SimCluster::shape(1, 2).separate_keepers(3))
}

async fn replaced_on(images: &Arc<Images>, node: &str) -> Result<()> {
    replaced_with(RemovalPolicy::default(), images, node).await
}

async fn replaced_with(policy: RemovalPolicy, images: &Arc<Images>, node: &str) -> Result<()> {
    let begun = begin(images.cx(), KIND, node, "test", &Idle).await?;
    let user_data = |spec: &NodeSpec| Ok(format!("install {}", spec.version));
    match plan(&begun, policy, &Setup { user_data: &user_data, ..setup() }).await {
        Ok(ready) => begun.execute(&ready.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

fn runs(sim: &SimCluster, versions: &[(&str, &str)]) {
    sim.with(|state| {
        for (node, version) in versions {
            state.machine_mut(node).clickhouse.version = (*version).into();
        }
    });
}

fn version_of(sim: &SimCluster, node: &str) -> String {
    let live = |state: &mut State| -> Vec<_> {
        let live = state.machines.iter().filter(|m| m.is_live() && m.name() == node);
        live.map(|m| m.clickhouse.version.clone()).collect()
    };
    let [version] = &sim.with(live)[..] else { panic!("not one {node}") };
    version.clone()
}

/// What `kh local` did: the cluster was upgraded, and the image of each node still has the old version.
#[tokio::test(start_paused = true)]
async fn a_new_machine_runs_what_the_cluster_was_upgraded_to() {
    for (build, node, new) in WAYS {
        let images = Arc::new(Images::from_before(&build()));
        replaced_on(&images, node).await.unwrap();
        assert_eq!(version_of(&images.sim, new), NOW, "{node}");
        assert_eq!(*images.built.lock().unwrap(), [format!("node:{NOW}")]);
        let machine = launched(&images.sim);
        assert_eq!(machine.tags["keephouse-op:version"], NOW);
        // On EC2 the user data installs it.
        let request = images.sim.with(|state| state.machine(machine.id.as_str()).request.clone()).unwrap();
        assert_eq!(request.user_data, format!("install {NOW}"));
    }
}

/// While an upgrade is under way both versions are right. A new replica takes the older one, which the upgrade then
/// brings up like any other. A disk needs what wrote it, or a newer one.
#[tokio::test(start_paused = true)]
async fn in_the_middle_of_an_upgrade_the_peers_decide() {
    let silent: Build = || {
        let sim = network_disks();
        go_silent(&sim);
        sim
    };
    let cases = [
        (network_disks as Build, "s1r1", [("s1r1", NOW), ("s1r2", BEFORE), ("s1r3", BEFORE)], "s1r1", NOW),
        (network_disks, "s1r1", [("s1r1", BEFORE), ("s1r2", NOW), ("s1r3", BEFORE)], "s1r1", BEFORE),
        // It cannot say what it ran.
        (silent, "s1r1", [("s1r1", NOW), ("s1r2", BEFORE), ("s1r3", NOW)], "s1r1", NOW),
        (local_disks, "s1r1", [("s1r1", NOW), ("s1r2", BEFORE), ("s1r3", NOW)], "s1r4", BEFORE),
        (lost_replica, "s1r1", [("s1r1", BEFORE), ("s1r2", NOW), ("s1r3", NOW)], "s1r4", NOW),
        // The servers come first, and the Keeper nodes later.
        (keepers, "k1", [("k1", NOW), ("k2", BEFORE), ("k3", NOW)], "k4", BEFORE),
    ];
    for (build, node, versions, new, wanted) in cases {
        let sim = build();
        sim.with(|state| versions.map(|(name, version)| state.machine_mut(name).clickhouse.version = version.into()));
        pin_new_keepers(&sim);
        let images = Arc::new(Images::from_before(&sim));
        let ended = replaced_on(&images, node).await;
        ended.unwrap_or_else(|error| panic!("{versions:?}: {error}"));
        assert_eq!(version_of(&sim, new), wanted, "{node} of {versions:?}");
    }
}

/// Another shard says nothing about this one. Its servers may be on either side of an upgrade.
#[tokio::test(start_paused = true)]
async fn another_shard_does_not_decide() {
    let sim = ready(SimCluster::shape(2, 2).separate_keepers(3).local_disks());
    runs(&sim, &[("s2r1", BEFORE), ("s2r2", BEFORE)]);
    let images = Arc::new(Images::from_before(&sim));
    replaced_on(&images, "s1r1").await.unwrap();
    assert_eq!(version_of(&sim, "s1r3"), NOW);
}

/// The image was said to be right and is not, or a script on it has installed something else.
#[tokio::test(start_paused = true)]
async fn a_new_machine_with_another_version_gets_nothing() {
    for (build, node, new) in WAYS {
        let sim = build();
        let step: &'static str = format!("launch:{new}").leak();
        let begun = begin(sim.op_cx(), KIND, node, "test", &Idle).await.unwrap();
        let events = After::new(step, &sim, has_the_older_one);
        let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
        let ready = plan(&begun, RemovalPolicy::default(), &setup()).await.unwrap();
        let ended = begun.execute(&ready.plan).await;
        let said = format!("{ended:?}");
        assert_eq!(rules(ended), ["wrong-version"], "{node}");
        assert!(said.contains(BEFORE) && said.contains(NOW) && said.contains(launched(&sim).id.as_str()), "{said}");
        events.started();

        let journal = sim.journal();
        for call in ["terminate", "stop i-", "detach_disk", "detach_traffic", "keeper_add", "CREATE TABLE"] {
            assert_eq!(journal.count(call), 0, "{node}: {call}\n{journal}");
        }
        let is_lost = build().with(|state| !state.machine(node).is_live());
        assert!(is_lost || node == "k1" || old_serves(&sim), "{node}");
    }
}

/// The version changes after the check, so only the running server can tell.
#[tokio::test(start_paused = true)]
async fn the_old_machine_stays_until_the_new_server_runs_the_right_version() {
    for (build, step) in [(network_disks as Build, "move-name:s1r1.sim"), (local_disks, "add-keeper:s1r4")] {
        let sim = build();
        let ended = tokio::time::timeout(Duration::from_secs(8 * 60), struck(&sim, step, has_the_older_one)).await;
        assert!(ended.is_err(), "it did not wait: {ended:?}");
        let new = launched(&sim).id;
        let version =
            |state: &mut State| std::mem::replace(&mut state.machine_mut(new.as_str()).clickhouse.version, NOW.into());
        assert_eq!(sim.with(version), BEFORE, "nothing was wrong");
        assert_eq!(sim.journal().count("terminate"), 0, "{}", sim.journal());

        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        assert_eq!(sim.journal().count("terminate"), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn without_a_version_nothing_is_launched() {
    let sim = ready(SimCluster::shape(1, 1).separate_keepers(3));
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    let images = Arc::new(Images::from_before(&sim));
    assert_eq!(rules(replaced_on(&images, "s1r1").await), ["unknown-version"]);
    assert!(images.built.lock().unwrap().is_empty() && sim.journal().count("launch") == 0);
}

/// Killed between the image and the launch, or right after the launch.
#[tokio::test(start_paused = true)]
async fn a_second_run_builds_no_second_image_and_launches_no_second_machine() {
    let count = |sim: &SimCluster| sim.with(|s| s.machines.iter().filter(|m| m.request.is_some()).count());
    for (build, node, new) in WAYS {
        let images = Arc::new(Images::from_before(&build()));
        replaced_on(&images, node).await.unwrap();
        let launch = images.sim.journal().0.iter().position(|call| call.kind == Kind::Launch).unwrap() + 1;
        for point in [CrashPoint::Before(launch), CrashPoint::After(launch)] {
            let sim = build();
            let first = Images::from_before(&sim);
            // The provider keeps what the first run has built.
            let provider = std::sync::Mutex::new(None);
            let ended = sim.run_until(point, async |caller| {
                let images = Arc::new(first.seen_by(&caller));
                *provider.lock().unwrap() = Some(images.clone());
                replaced_on(&images, node).await
            });
            assert!(ended.await.is_none(), "it did not die");
            let built = provider.into_inner().unwrap().unwrap();
            assert_eq!(count(&sim), usize::from(matches!(point, CrashPoint::After(_))));
            assert_eq!(*built.built.lock().unwrap(), [format!("node:{NOW}")], "it died too early");
            let images = Arc::new(built.seen_by(&sim));
            replaced_on(&images, node).await.unwrap();
            assert_eq!(count(&sim), 1, "{node} at {point:?}");
            assert_eq!(*images.built.lock().unwrap(), [format!("node:{NOW}")]);
            assert_eq!(version_of(&sim, new), NOW);
        }
    }
}

/// The upgrade had reached this server and not yet its peers. Once it is switched off, nobody can tell by its peers that
/// their version is too old for its disk. The first new machine can be lost too, and forgotten.
#[tokio::test(start_paused = true)]
async fn a_later_run_goes_on_with_the_version_of_the_disk() {
    let build = || {
        let sim = network_disks();
        runs(&sim, &[("s1r2", BEFORE), ("s1r3", BEFORE)]);
        sim
    };
    let run = async |sim: SimCluster| {
        replaced_on(&Arc::new(Images { sim, built: std::sync::Mutex::default() }), "s1r1").await
    };
    let whole = build();
    Images::from_before(&whole);
    run(whole.clone()).await.unwrap();
    let off = whole.journal().0.iter().position(|call| call.kind == Kind::Stop).unwrap() + 1;
    for is_new_one_lost in [false, true] {
        let sim = build();
        Images::from_before(&sim);
        assert!(sim.run_until(CrashPoint::After(off), run).await.is_none());
        let first = launched(&sim).id;
        if is_new_one_lost {
            sim.with(|state| {
                state.terminate_machine(first.as_str());
                forget(state, first.as_str());
            });
        }
        run(sim.clone()).await.unwrap();
        assert_eq!(launched(&sim).id != first, is_new_one_lost);
        assert_eq!(version_of(&sim, "s1r1"), NOW, "an older version opened the disk");
    }
}

/// The operation that once launched the old machine has noted its version there, and the cluster was upgraded since. A
/// second machine is needed, because the first one was lost.
#[tokio::test(start_paused = true)]
async fn an_old_note_does_not_decide() {
    type Moment = fn(&keephouse_testkit::Call) -> bool;
    let marked: Moment = |call| call.kind == Kind::SetTags && call.text.contains("retiring");
    // With the next Keeper id the provider takes a different request.
    let joined: Moment = |call| call.text.starts_with("CREATE TABLE");
    let network: Build = || ready(SimCluster::shape(1, 3).separate_keepers(3));
    let local: Build = || ready(SimCluster::shape(1, 3).separate_keepers(3).local_disks());
    let silent: Build = || {
        let sim = local_disks();
        go_silent(&sim);
        sim
    };
    for (build, node, moment, noted, now) in [
        (network, "s1r1", marked, BEFORE, NOW),
        (local, "s1r1", marked, BEFORE, NOW),
        (silent, "s1r1", joined, "26.4.1.2", "26.7.5.3"),
        (keepers, "k1", marked, BEFORE, NOW),
    ] {
        let start = || {
            let sim = build();
            Images::from_before(&sim);
            sim.with(|state| {
                state.machines.iter_mut().for_each(|machine| machine.clickhouse.version = now.into());
                let tags = [(crate::version::NOTED, noted), (tags::OP_LAUNCHED_BY, "replace:x:1")];
                state.machine_mut(node).tags.extend(tags.map(|(key, value)| (key.to_owned(), value.to_owned())));
            });
            sim
        };
        let policy = RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() };
        let run = async |sim: SimCluster| {
            replaced_with(policy, &Arc::new(Images { sim, built: std::sync::Mutex::default() }), node).await
        };
        let whole = start();
        run(whole.clone()).await.unwrap();
        let point = whole.journal().0.iter().position(moment).unwrap() + 1;

        let sim = start();
        assert!(sim.run_until(CrashPoint::After(point), run).await.is_none());
        let first = launched(&sim).id;
        sim.with(|state| {
            state.terminate_machine(first.as_str());
            forget(state, first.as_str());
        });
        let ended = run(sim.clone()).await;
        let second = launched(&sim);
        assert!(second.id != first, "{node}: {ended:?}");
        assert_eq!(version_of(&sim, &second.name), now, "instead of {node}: {ended:?}");
        ended.unwrap();
    }
}

/// The first server to be upgraded has crashed. Nobody can ask it, but its machine tells what has written the disk.
#[tokio::test(start_paused = true)]
async fn a_server_that_is_down_still_has_its_version() {
    let sim = ready(SimCluster::shape(1, 3).separate_keepers(3));
    runs(&sim, &[("s1r2", BEFORE), ("s1r3", BEFORE)]);
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    let images = Arc::new(Images::from_before(&sim));
    replaced_on(&images, "s1r1").await.unwrap();
    assert_eq!(version_of(&sim, "s1r1"), NOW, "an older version opened the disk");
}

/// Until the upgrade is finished, all servers write only what the old version can read. The new one does so too, from
/// its first part on.
#[tokio::test(start_paused = true)]
async fn a_new_server_follows_the_pin_of_an_unfinished_upgrade() {
    for (build, node, new) in WAYS {
        let sim = build();
        not_finished(&sim);
        replaced(sim.clone(), node, RemovalPolicy::default()).await.unwrap();
        let id = launched(&sim).id;
        let has_pin = sim.with(|state| state.machine(id.as_str()).files.contains_key(PIN_PATH));
        if node == "k1" {
            assert!(!has_pin, "it has no server");
            continue;
        }
        follows_the_pin(&sim);
        let journal = sim.journal();
        let place = format!("{new} put_file {PIN_PATH}");
        if new == "s1r1" {
            journal.assert_order(&[&place, "attach_disk"]);
        } else {
            journal.assert_order(&[&place, "start the new ClickHouse again", "CREATE TABLE"]);
        }

        // One that does not follow it gets no clients, and the old machine stays.
        let sim = build();
        not_finished(&sim);
        let deaf = |sim: &SimCluster| set(sim, launched(sim).id.as_str(), "deaf", "yes");
        let ended = struck(&sim, format!("launch:{new}").leak(), deaf).await;
        assert_eq!(rules(ended), ["pin-not-effective"], "{node}");
        assert_eq!(sim.journal().count("terminate"), 0);
    }
}

/// A Keeper beside a server gets the version of the server. The others may be older, and cannot read its snapshots then.
#[tokio::test(start_paused = true)]
async fn a_keeper_beside_a_server_writes_what_the_others_can_read() {
    for (others, is_pinned) in [(BEFORE, true), (NOW, false)] {
        let sim = network_disks();
        runs(&sim, &[("s1r2", others), ("s1r3", others)]);
        let images = Arc::new(Images::from_before(&sim));
        let begun = begin(images.cx(), KIND, "s1r1", "test", &Idle).await.unwrap();
        let ready = plan(&begun, RemovalPolicy::default(), &setup()).await.unwrap();
        let told = ready.plan.will_not.iter().any(|line| line.contains(&format!("`kh upgrade {NOW} --keeper`")));
        assert_eq!(told, is_pinned, "{:?}", ready.plan.will_not);
        begun.execute(&ready.plan).await.unwrap();
        let id = launched(&sim).id;
        let has_file = sim.with(|state| state.machine(id.as_str()).files.contains_key(KEEPER_PIN));
        assert_eq!(has_file, is_pinned);
        if is_pinned {
            sim.journal().assert_order(&[&format!("s1r1 put_file {KEEPER_PIN}"), "keeper_add"]);
        }
    }

    // The other way round it cannot read theirs, unless they have the pin.
    let sim = local_disks();
    runs(&sim, &[("s1r1", BEFORE)]);
    let refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    let said = format!("{refused:?}");
    assert_eq!(rules(refused), ["mixed-versions"]);
    assert!(said.contains(&format!("`kh upgrade {NOW}`")), "{said}");
    assert_eq!(sim.journal().count("launch"), 0);
    pin_new_keepers(&sim);
    replaced(sim, "s1r1", RemovalPolicy::default()).await.unwrap();
}
