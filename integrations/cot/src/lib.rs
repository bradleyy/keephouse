//! ClickHouse for [Cot](https://cot.rs) projects: migrations, tables, a client for handlers, and tests.
//!
//! One line adds the command `clickhouse` to the project, with `new`, `make`, `plan`, `apply`, `down`, `status`,
//! `check`, `repair` and `settle`:
//!
//! ```no_run
//! use cot::Project;
//! use cot::cli::Cli;
//!
//! struct Shop;
//!
//! impl Project for Shop {
//!     fn register_tasks(&self, cli: &mut Cli) {
//!         cli.add_task(cot_keephouse::commands());
//!     }
//! }
//! ```
//!
//! It reads the section `[clickhouse]` of the project's configuration. The README has all keys and a start in five
//! minutes, and `docs/migrations.md` of keephouse describes the files.
//!
//! - [`clickhouse_table!`] declares a table, from which `clickhouse make` writes migrations.
//! - [`after_clickhouse!`] keeps a migration of Cot back until a ClickHouse migration is applied.
//! - [`ClickHouse`] gives a handler a client. [`ClickHouseMiddleware`] makes it.

mod client;
mod command;
mod cot_migrations;
mod gate;
mod settings;
mod table;
#[cfg(feature = "test")]
pub mod test;
mod verbs;
mod work;

pub use client::{ClickHouse, ClickHouseMiddleware, WithClient, client};
pub use command::{Commands, commands};
use keephouse_app::App;
#[doc(inline)]
pub use keephouse_app::table::ClickHouseView;
#[doc(inline)]
pub use keephouse_app::{clickhouse_table, clickhouse_view};
pub use table::ClickHouseTable;

const APP: App = App { name: "cot", command: "clickhouse" };

/// What the macros expand to.
#[doc(hidden)]
pub mod __private {
    pub use crate::gate::{Gated, pass};
    pub use cot;
    pub use inventory;
}
