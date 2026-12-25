//! ClickHouse for [rustango](https://github.com/ujeenet/rustango) projects: migrations, and tables declared from models.
//!
//! The crate registers itself. Naming it anywhere in the program adds the command `manage clickhouse`, with `new`,
//! `make`, `plan`, `apply`, `down`, `status`, `check`, `repair` and `settle`:
//!
//! ```
//! use rustango_keephouse as _;
//! # fn main() {}
//! ```
//!
//! It reads `config/clickhouse.toml`. The README has all keys and a start in five minutes, and `docs/migrations.md` of
//! keephouse describes the files.
//!
//! - [`clickhouse_table!`] says how ClickHouse stores a model, and `clickhouse make` writes migrations from that.
//! - [`after_clickhouse!`] keeps a migration of rustango back until a ClickHouse migration is applied.

mod command;
mod files;
mod gate;
mod ledger;
mod needs;
mod settings;
mod table;
mod types;
mod verbs;

use keephouse_app::App;
#[doc(inline)]
pub use keephouse_app::table::ClickHouseView;
#[doc(inline)]
pub use keephouse_app::{clickhouse_table, clickhouse_view};
pub use table::ClickHouseTable;

const APP: App = App { name: "rustango", command: "manage clickhouse" };

/// What the macros expand to.
#[doc(hidden)]
pub mod __private {
    pub use crate::gate::{Gate, pass};
    pub use {inventory, rustango};
}
