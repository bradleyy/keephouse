//! ClickHouse schema migrations that every replica really has.
//!
//! ClickHouse has no transactions for schema changes. A statement can work on one replica and fail on
//! another, and a server can say yes to something that never happens. So a step counts as done when
//! every host shows its effect, and a run that died is continued by looking at the hosts, never by
//! guessing. `docs/migrations.md` describes files, plans, the ledger and the JSON form.
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use keephouse_migrate::{Engine, Options, Request, Set, Source, connect::by_address};
//! use keephouse_server::Credentials;
//!
//! # async fn example() -> keephouse_core::Result<()> {
//! let hosts = ["https://ch1.internal:8443".to_owned(), "https://ch2.internal:8443".to_owned()];
//! let target = by_address(&hosts, Some("main".into()), None, &Credentials::new("migrator", None)?)?;
//! let engine = Engine::connect(target, Options::default(), Arc::new(|event| println!("{event:?}"))).await?;
//!
//! let set = Set::read(&[Source { scope: None, folder: "migrations".into() }])?;
//! let request = Request::default();
//! let plan = engine.plan(&set, &request).await?;
//! engine.apply(&set, &request, Some(&plan)).await?;
//! # Ok(())
//! # }
//! ```
//!
//! How the parts fit together: [`files`] reads and orders the files, and [`action`] says what each
//! statement does. `planning` picks the migrations of a request, `preflight` looks for obstacles and
//! `route` says where a statement goes. `run` carries one out: it writes to the `ledger`, sends, asks
//! for the `facts` and lets `judge` decide.

pub mod action;
pub mod catchup;
mod changes;
pub mod cluster;
pub mod connect;
mod cost;
pub mod engine;
mod facts;
pub mod files;
pub mod generate;
mod history;
mod inspect;
mod judge;
mod ledger;
mod marks;
pub mod operation;
mod planning;
mod preflight;
mod reads;
mod rebuild;
pub mod report;
mod route;
mod run;

pub use engine::{Engine, Held, Listener, Options, Ruling};
pub use files::{Direction, Set, Source};
pub use ledger::{StepId, at_work};
pub use planning::{Goal, Request};
pub use route::Route;
