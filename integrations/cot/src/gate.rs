//! A Cot migration that needs a ClickHouse one first.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use cot::db::migrations::MigrationEngineError;
use keephouse_app::gate::{self, Fix};
use keephouse_core::Error;

use crate::APP;
use crate::settings::Settings;

/// Cot gives a migration nothing but the database, so the settings come this way.
struct Gate {
    settings: Option<std::result::Result<Settings, String>>,
    /// The ClickHouse migrations that `apply --with-cot` has seen in the ledger while it had the lock.
    applied: BTreeSet<String>,
    /// In tests that have no ClickHouse, or build the two databases in another order.
    open: bool,
}

static GATE: Mutex<Gate> = Mutex::new(Gate { settings: None, applied: BTreeSet::new(), open: false });

fn gate() -> MutexGuard<'static, Gate> {
    GATE.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn configure(settings: std::result::Result<Settings, String>) {
    gate().settings = Some(settings);
}

pub(crate) fn vouch_for(id: &str) {
    gate().applied.insert(id.to_owned());
}

#[cfg(feature = "test")]
pub(crate) fn open() {
    gate().open = true;
}

/// A gate that is compiled into the program. Cot does not say which operations a migration has.
#[derive(Debug)]
pub struct Gated {
    /// The ClickHouse migration.
    pub id: &'static str,
    /// The migration of Cot that waits for it.
    pub app: &'static str,
    pub migration: &'static str,
    pub file: &'static str,
    pub line: u32,
}

inventory::collect!(Gated);

impl Gated {
    pub fn token(&self) -> String {
        APP.token(self.app, self.migration)
    }
}

/// # Errors
/// When the ClickHouse migration `id` is not applied, or nobody can tell.
pub async fn pass(id: &str) -> cot::db::Result<()> {
    let settings = {
        let gate = gate();
        if gate.open || gate.applied.contains(id) {
            return Ok(());
        }
        gate.settings.clone()
    };
    let settings = match settings {
        None => Err(Error::Config(
            "nobody said where ClickHouse is. Add ClickHouseMiddleware to the project's middlewares".into(),
        )),
        Some(settings) => settings.map_err(|error| Error::Other(error.into())),
    };
    let fix = Fix {
        missing: |_| "Run the command `clickhouse apply --with-cot` of this program before its servers start".into(),
        again: "Start the server again",
    };
    gate::pass(APP, settings, &[id], &fix).await.map_err(|why| MigrationEngineError::Custom(why).into())
}

/// The operations of a migration of Cot that may only run once a ClickHouse migration is applied.
///
/// Write it into the file that `cot migration make` has made, around its operations:
///
/// ```
/// pub(super) struct Migration;
///
/// impl cot::db::migrations::Migration for Migration {
///     const APP_NAME: &'static str = "shop";
///     const MIGRATION_NAME: &'static str = "m_0002_reports";
///     const DEPENDENCIES: &'static [cot::db::migrations::MigrationDependency] = &[];
///     const OPERATIONS: &'static [cot::db::migrations::Operation] =
///         cot_keephouse::after_clickhouse!("0001_page_view", [
///             // What `cot migration make` wrote.
///         ]);
/// }
/// # fn main() {}
/// ```
///
/// A server that starts too early stops with a message, before it changes anything for this migration. So does one that
/// starts while another run may be taking the ClickHouse migration back. `clickhouse apply --with-cot` applies both sides
/// in the right order.
///
/// The gate is always the first operation, because Cot has no transaction: what stood before it would run again at each
/// start, and fail. So this is the whole list, and cannot stand inside of one:
///
/// ```compile_fail,E0308
/// # use cot::db::migrations::Operation;
/// # struct Migration;
/// # impl cot::db::migrations::Migration for Migration {
/// #     const APP_NAME: &'static str = "shop";
/// #     const MIGRATION_NAME: &'static str = "m_0002_reports";
/// #     const DEPENDENCIES: &'static [cot::db::migrations::MigrationDependency] = &[];
/// const OPERATIONS: &'static [Operation] = &[cot_keephouse::after_clickhouse!("0001_page_view", [])];
/// # }
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! after_clickhouse {
    ($id:literal, [$($operation:expr),* $(,)?]) => {
        &[
            {
                use $crate::__private::cot::db::{Result, migrations::MigrationContext, migrations::migration_op};
                $crate::__private::inventory::submit! {
                    $crate::__private::Gated {
                        id: $id,
                        app: <Migration as $crate::__private::cot::db::migrations::Migration>::APP_NAME,
                        migration: <Migration as $crate::__private::cot::db::migrations::Migration>::MIGRATION_NAME,
                        file: file!(),
                        line: line!(),
                    }
                }
                #[migration_op]
                async fn forwards(_: MigrationContext<'_>) -> Result<()> {
                    $crate::__private::pass($id).await
                }
                // Going back needs nothing from ClickHouse, and Cot refuses to go back over an operation without it.
                #[migration_op]
                async fn backwards(_: MigrationContext<'_>) -> Result<()> {
                    Ok(())
                }
                $crate::__private::cot::db::migrations::Operation::custom(forwards).backwards(backwards).build()
            },
            $($operation),*
        ]
    };
}
