//! What every implementation of the provider traits must do.
//!
//! Each function checks one promise and panics when it is broken. [`cloud::all`], [`exec::all`],
//! [`sql::all`], [`keeper::all`] and [`keeper::membership`] run the whole suites. The simulator passes
//! them in `tests/contract.rs`; real ClickHouse and Keeper containers in `tests/docker.rs` and
//! `tests/keeper.rs`. They change only what they create themselves.
//!
//! Some promises are about a situation that only the provider's own tests can arrange. The suites leave these out:
//! [`cloud::a_half_registered_node_is_neither_in_nor_out`], [`cloud::a_node_whose_clients_stay_is_draining`] and
//! [`keeper::a_member_without_a_leader_waits`]. A cluster without a load balancer has
//! [`cloud::all_without_a_load_balancer`].
//!
//! [`Cloud`](keephouse_core::cloud::Cloud) can tell whether a node takes client traffic, but not whether
//! clients really reach it, or what became of the user data. Nor can a suite see the logs of a provider, its process
//! list or the command history that it keeps, where a secret could be left. An implementation needs tests of its own
//! for all of these.

#![allow(clippy::missing_panics_doc)]

use std::time::Duration;

use keephouse_core::{Node, NodeId};
use tokio::time::Instant;

pub mod cloud;
pub mod exec;
pub mod keeper;
pub mod sql;

/// How long a call with a timeout of a second or two may take before it counts as hung.
const PATIENCE: Duration = Duration::from_secs(60);

/// A node like `node` that does not exist.
fn nobody(node: &Node) -> Node {
    Node {
        id: NodeId::new("i-keephouse-no-such-node"),
        name: "keephouse-no-such-node".into(),
        host: "keephouse-no-such-node.invalid".into(),
        ..node.clone()
    }
}

/// A call that must fail, and must do so soon.
async fn fails_soon<T: std::fmt::Debug>(
    what: &str,
    call: impl Future<Output = keephouse_core::Result<T>>,
) -> keephouse_core::Error {
    let started = Instant::now();
    let result = tokio::time::timeout(PATIENCE * 2, call).await;
    let Ok(result) = result else { panic!("{what}: hangs and ignores its timeout") };
    assert!(started.elapsed() < PATIENCE, "{what}: took {:?} to fail", started.elapsed());
    match result {
        Err(error) => error,
        Ok(value) => panic!("{what}: should be an error, but it is {value:?}"),
    }
}
