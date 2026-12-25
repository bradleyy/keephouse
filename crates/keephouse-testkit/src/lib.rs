//! What the other keephouse crates test against.
//!
//! - [`SimCluster`]: a cluster in memory that implements `Cloud`, `NodeExec`, `Sql` and `Keeper` over
//!   one shared [`state::State`]. [`SimCluster::op_cx`] puts them into the context of a plan,
//!   [`SimCluster::locked_cx`] takes the lock first, and [`SimCluster::check_cx`] is for checks.
//! - [`On`] and [`Fault`] make single calls fail, hang or lose their reply.
//! - [`Journal`] lists every call and can assert their order.
//! - [`crash_everywhere`] kills an operation at every call and runs it again.
//! - [`contract`]: what every implementation of the four traits must do. The simulator keeps the promises of `Cloud`
//!   and `Keeper`.
//! - [`docker`]: containers with real servers, which are removed when the test ends.
//!
//! ```
//! use keephouse_core::sql::{Query, Sql};
//! use keephouse_testkit::{Fault, Kind, On, SimCluster};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! // Two shards of two replicas, Keeper on the first three servers, one replicated table.
//! let sim = SimCluster::shape(2, 2).table("app.events", 5).build();
//!
//! // Change the cluster behind the back of the code under test.
//! sim.with(|state| state.machine_mut("s1r2").reachable = false);
//!
//! // Answer a statement that the simulator does not know.
//! sim.on_sql("SELECT uptime()", |_, _| {
//!     Ok(keephouse_core::sql::Rows { columns: vec!["uptime()".into()], rows: vec![vec![60.into()]] })
//! });
//!
//! // The first query on s1r1 fails.
//! sim.inject(On::next(Kind::Query).matching("s1r1"), Fault::Fails("too many connections".into()));
//!
//! let (node, query) = (sim.node("s1r1"), Query::new("SELECT uptime()"));
//! assert!(sim.query(&node, &query).await.is_err());
//! assert!(sim.query(&node, &query).await.is_ok());
//! assert!(sim.query(&sim.node("s1r2"), &query).await.is_err());
//! sim.assert_faults_used();
//! # }
//! ```
//!
//! Everything that takes time uses tokio's clock, `launched_at` included. Under
//! `#[tokio::test(start_paused = true)]` a wait costs nothing.

mod builder;
mod builtin;
pub mod contract;
mod crash;
pub mod docker;
mod fault;
mod journal;
mod keeper;
mod permit;
mod reads;
mod respond;
mod shell;
mod sim;
pub mod state;

pub use builder::{Builder, VERSION};
pub use crash::{CrashPoint, crash_everywhere};
pub use fault::{Fault, On};
pub use journal::{Call, Journal, Kind, Outcome};
pub use permit::{permit, stale_permit};
pub use respond::Ask;
pub use sim::SimCluster;
