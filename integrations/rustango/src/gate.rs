//! A migration of rustango that needs a ClickHouse one first.

use keephouse_app::gate::{self, Fix};
use keephouse_core::Refusal;
use rustango::migrate::v2::StepError;

use crate::APP;
use crate::settings::Settings;

/// A gate that is compiled into the program, for the other direction: `clickhouse down` asks what needs a file.
#[derive(Debug, Clone, Copy)]
pub struct Gate {
    pub app: &'static str,
    /// The migration of rustango that waits.
    pub migration: &'static str,
    /// The ClickHouse migrations that it waits for.
    pub needs: &'static [&'static str],
    pub file: &'static str,
    pub line: u32,
}

inventory::collect!(Gate);

impl Gate {
    pub(crate) fn token(&self) -> String {
        APP.token(self.app, self.migration)
    }
}

/// # Errors
/// When one of the ClickHouse migrations `needs` is not applied, or nobody can tell.
pub async fn pass(needs: &[&str]) -> Result<(), StepError> {
    // rustango gives a step nothing but the connection, so the settings are read here.
    let settings = Settings::load()
        .and_then(|settings| if settings.is_per_tenant() { Err(no_tenant().into()) } else { Ok(settings.clickhouse) });
    let fix = Fix {
        missing: |missing| {
            // Not all of them: one that comes later may wait for the very migration that is waiting here.
            let last = missing.iter().max_by_key(|id| in_order(id)).map_or("", String::as_str);
            format!("Run `manage clickhouse apply {last}`, then `manage dbmigrate apply` again")
        },
        again: "Run `manage dbmigrate apply` again",
    };
    gate::pass(APP, settings, needs, &fix).await.map_err(StepError::Message)
}

/// Why there are no gates where each tenant has a database of its own.
pub(crate) fn no_tenant() -> Refusal {
    let reason = "each tenant has a ClickHouse database of its own, and rustango does not tell a gate for which tenant it \
                  is asked";
    Refusal::new("gate-per-tenant", reason).with_fix(
        "Take after_clickhouse! and its operation away, and run `manage clickhouse apply --all-tenants` before `manage \
         dbmigrate apply`",
    )
}

/// The names of files run in the order of their numbers.
fn in_order(id: &str) -> (u64, &str) {
    let digits = id.bytes().take_while(u8::is_ascii_digit).count();
    (id[..digits].parse().unwrap_or(0), id)
}

/// A migration of rustango that may only run once ClickHouse migrations are applied.
///
/// ```
/// use rustango_keephouse::after_clickhouse;
///
/// after_clickhouse!("shop", "0002_reports", ["0001_page_view"]);
/// # fn main() {}
/// ```
///
/// That is the app, the migration, and the ClickHouse files without `.sql`. The migration also needs an operation that
/// makes rustango ask, before all its other ones. `clickhouse plan` prints it for you to paste as long as it is missing:
///
/// ```json
/// {"op": "data_rust", "v": 1, "id": "0002_reports", "tables": {"read": [], "write": []},
///  "down": {"noop": "it only reads"}, "on_fresh": "skip"}
/// ```
///
/// `manage dbmigrate apply` then stops there with a message until `manage clickhouse apply` has run. A new database goes
/// past the gate, because it holds nothing yet that could depend on ClickHouse.
#[macro_export]
macro_rules! after_clickhouse {
    ($app:literal, $migration:literal, [$($needs:literal),+ $(,)?] $(,)?) => {
        const _: () = {
            use $crate::__private::rustango::migrate::v2::{Batch, StepCtx, StepResult};
            $crate::__private::inventory::submit! {
                $crate::__private::Gate {
                    app: $app,
                    migration: $migration,
                    needs: &[$($needs),+],
                    file: file!(),
                    line: line!(),
                }
            }
            // rustango keeps a hash of this block, and `manage dbmigrate check` warns of a step that has changed since.
            #[$crate::__private::rustango::data_step(app = $app, id = $migration)]
            impl AfterClickHouse {
                async fn up(_: &mut StepCtx<'_>, batch: Batch) -> StepResult {
                    $crate::__private::pass(&[$($needs),+]).await?;
                    Ok(batch.done())
                }
            }
        };
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_count_and_not_their_digits() {
        assert_eq!(["10_a", "9_b", "0002_c"].iter().max_by_key(|id| in_order(id)), Some(&"10_a"));
        assert!(in_order("x") < in_order("1_a"));
    }
}
