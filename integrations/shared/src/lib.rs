//! What `cot-keephouse` and `rustango-keephouse` have in common: the command `clickhouse` with its verbs, flags, output
//! and settings, the gate that keeps a migration of the framework back, and the declaration of tables. Nothing here
//! knows either framework, and nobody else should build on it.

mod app;
pub mod command;
pub mod consent;
pub mod gate;
pub mod ledger;
pub mod needs;
pub mod output;
pub mod settings;
pub mod table;
pub mod verbs;

pub use app::App;
pub use clap;

/// What the macros expand to.
#[doc(hidden)]
pub mod __private {
    pub use inventory;
}
