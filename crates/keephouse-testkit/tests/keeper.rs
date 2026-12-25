//! The simulated Keeper ensemble falls into the traps that real ones showed on the same walk. The record is from
//! containers of 26.3.84.3, 26.8.74.6, 26.10.39.10, 26.11.29.11 and 26.12.5.12.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::keeper::{Keeper, Member};
use keephouse_core::{Node, tags};
use keephouse_testkit::SimCluster;

/// `k1` to `k3`, and `k4`, which lists the others and has not been started.
async fn ensemble(version: &str) -> (SimCluster, [Node; 4]) {
    let sim = SimCluster::shape(1, 1).version(version).build();
    let tags = [(tags::NAME, "k4"), (tags::HOST, "k4.sim"), (tags::KEEPER_ID, "4")];
    let request = LaunchRequest {
        like: sim.node("k1").id,
        name: "k4".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: "k4".into(),
    };
    let joiner = sim.launch(&request).await.unwrap();
    sim.point_name("k4.sim", &joiner.id).await.unwrap();
    sim.with(|s| s.stop_machine("k4"));
    let nodes = ["k1", "k2", "k3", "k4"].map(|name| sim.node(name));
    (sim, nodes)
}

/// Walks into every trap, and writes down what can be seen.
async fn walk(sim: &SimCluster, [k1, k2, k3, k4]: &[Node; 4]) -> String {
    let mut seen = Vec::new();
    let ids = async |via: &Node| match sim.members(via).await {
        Ok(members) => format!("{:?}", members.iter().map(|m| m.id).collect::<Vec<_>>()),
        Err(_) => "no answer".into(),
    };
    let role = async |node: &Node| match sim.status(node).await {
        Ok(status) => format!("{:?}", status.role),
        Err(_) => "no answer".into(),
    };
    let key = async |via: &Node| {
        let key = sim.get(via, "/walk/key").await.unwrap().unwrap();
        format!("{} at {}", key.data, key.version)
    };
    let quiet = || tokio::time::sleep(Duration::from_secs(15));
    let down = async |node: &Node| {
        sim.with(|s| s.stop_machine(node.name.as_str()));
        quiet().await;
    };
    let up = async |node: &Node| {
        sim.with(|s| s.start_machine(node.name.as_str()));
        quiet().await;
    };
    macro_rules! note {
        ($($what:tt)*) => { seen.push(format!($($what)*)) };
    }

    for (left, lost) in [(k1, [k2, k3]), (k2, [k1, k3])] {
        sim.request_leadership(k1).await.unwrap();
        for node in lost {
            down(node).await;
        }
        note!("only {} is left: members {}, it says {}", left.name, ids(left).await, role(left).await);
        for node in lost {
            up(node).await;
        }
        note!("all are back: members {}", ids(left).await);
    }
    sim.request_leadership(k1).await.unwrap();

    note!("versions: created {:?}", sim.create(k1, "/walk/key", "a").await.unwrap());
    for version in 0..3 {
        note!("set at {version}: {:?}", sim.set(k2, "/walk/key", &format!("b{version}"), version).await.unwrap());
    }
    note!("then {}", key(k1).await);
    note!("removed {:?}", sim.remove(k1, "/walk/key", 3).await.unwrap());
    note!("created again {:?}", sim.create(k1, "/walk/key", "c").await.unwrap());
    note!("a deleted key starts over: {}", key(k1).await);
    note!("a key with children: {}", sim.remove(k1, "/walk", 0).await.is_ok());

    up(k4).await;
    note!("the joiner listens: members {}, it says {}", ids(k1).await, role(k4).await);
    let member = Member { id: 4, host: k4.host.clone(), raft_port: 9234, votes: true };
    note!("add: {}", sim.request_add(k1, &member, k4).await.is_ok());
    note!("members {}, it says {}", ids(k1).await, role(k4).await);
    note!("add again: {}", sim.request_add(k1, &member, k4).await.is_ok());

    note!("remove k2: {}", sim.request_remove(k1, 2).await.is_ok());
    let before = sim.status(k2).await.unwrap().last_committed;
    sim.set(k1, "/walk/key", "d", 0).await.unwrap();
    let after = sim.status(k2).await.unwrap().last_committed;
    note!("members {}, k2 says {} and moves on: {}", ids(k1).await, role(k2).await, after > before);
    note!("k2 lists {}, reads: {}", ids(k2).await, sim.get(k2, "/walk/key").await.is_ok());

    down(k1).await;
    let leaders = [role(k3).await, role(k4).await].iter().filter(|r| *r == "Leader").count();
    note!("the leader is lost: {leaders} other leads, members {}", ids(k3).await);
    note!("nothing is lost: {}", key(k3).await);
    up(k1).await;
    note!("it is back and says {}", role(k1).await);

    sim.request_leadership(k3).await.unwrap();
    down(k4).await;
    note!("k4 is lost: members {}", ids(k3).await);
    note!("remove the live k1: {}", sim.request_remove(k3, 1).await.is_ok());
    note!("members {}, k3 says {}, k1 says {}", ids(k3).await, role(k3).await, role(k1).await);
    note!("set: {}", sim.set(k3, "/walk/key", "e", 1).await.is_ok());
    up(k4).await;
    note!("k4 is back: members {}", ids(k3).await);
    down(k4).await;
    note!("k4 is lost again: members {}, k3 says {}", ids(k3).await, role(k3).await);
    up(k4).await;
    note!("k4 is back again: {}", key(k3).await);
    down(k1).await;
    up(k1).await;
    note!("k1, removed and restarted: lists {}, says {}", ids(k1).await, role(k1).await);
    seen.join("\n")
}

fn recorded(version: &str) -> String {
    // The newest version counts the member that was just removed as a follower, because it still answers.
    let stuck_leader = if version.starts_with("26.12.") { "Leader" } else { "Alone" };
    format!(
        "only k1 is left: members no answer, it says Waiting\n\
         all are back: members [1, 2, 3]\n\
         only k2 is left: members no answer, it says Waiting\n\
         all are back: members [1, 2, 3]\n\
         versions: created true\n\
         set at 0: true\n\
         set at 1: true\n\
         set at 2: true\n\
         then b2 at 3\n\
         removed true\n\
         created again true\n\
         a deleted key starts over: c at 0\n\
         a key with children: false\n\
         the joiner listens: members [1, 2, 3], it says no answer\n\
         add: true\n\
         members [1, 2, 3, 4], it says Follower\n\
         add again: false\n\
         remove k2: true\n\
         members [1, 3, 4], k2 says Follower and moves on: false\n\
         k2 lists no answer, reads: false\n\
         the leader is lost: 1 other leads, members [1, 3, 4]\n\
         nothing is lost: d at 1\n\
         it is back and says Follower\n\
         k4 is lost: members [1, 3, 4]\n\
         remove the live k1: true\n\
         members no answer, k3 says {stuck_leader}, k1 says Follower\n\
         set: false\n\
         k4 is back: members [3, 4]\n\
         k4 is lost again: members no answer, k3 says Alone\n\
         k4 is back again: d at 1\n\
         k1, removed and restarted: lists no answer, says no answer"
    )
}

#[tokio::test(start_paused = true)]
async fn the_simulator_has_the_recorded_traps() {
    for version in ["26.8.74.6", "26.12.5.12"] {
        let (sim, nodes) = ensemble(version).await;
        assert_eq!(walk(&sim, &nodes).await, recorded(version), "{version}");
    }
}
