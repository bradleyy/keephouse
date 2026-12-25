//! What the engine's status leaves out of the ledger: the order in which things happened.

use keephouse_core::Result;
use keephouse_core::sql::{Query, Rows};
use keephouse_migrate::Direction;
use keephouse_migrate::cluster::Target;
use serde::Deserialize;

use crate::chain::DjangoMigration;

/// The last record of each kind about each name.
#[derive(Debug, Clone, Deserialize)]
struct Last {
    migration: String,
    event: String,
    direction: String,
    last: u64,
}

impl Last {
    /// Whether this is about a statement of that direction, and not about the whole of a name, which a person may have
    /// settled.
    fn is_step(&self, direction: Direction) -> bool {
        self.direction == direction.as_str() && !["applied", "reverted"].contains(&self.event.as_str())
    }
}

/// Stands in the place of an event for a number that a later run has passed over. Whoever wrote under it did nothing.
const SKIPPED: &str = "skipped";

#[derive(Debug, Default)]
pub(crate) struct Order(Vec<Last>);

impl Order {
    /// # Errors
    /// When no host can read the ledger.
    pub async fn read(target: &Target, scope: &str) -> Result<Self> {
        let query = Query::new(
            "WITH (SELECT groupUniqArrayArray(JSONExtract(detail, 'skipped', 'Array(UInt64)')) FROM keephouse.migrations \
             WHERE scope = {scope:String} AND event = 'locked') AS skipped, \
             (SELECT max(seq) FROM keephouse.migrations \
             WHERE scope = {scope:String} AND event = 'forgotten' AND NOT has(skipped, seq)) AS gone \
             SELECT migration, event, direction, max(seq) AS last FROM keephouse.migrations \
             WHERE scope = {scope:String} AND migration != '' AND seq > gone AND NOT has(skipped, seq) \
             GROUP BY migration, event, direction \
             UNION ALL SELECT '', 'skipped', '', arrayJoin(skipped)",
        )
        .param("scope", scope);
        Ok(Self::of(everywhere(target, &query).await?))
    }

    /// One host may lag behind, so what any of them has counts. But the one with a number that was passed over may not
    /// know yet that it was.
    fn of(mut records: Vec<Last>) -> Self {
        let skipped: Vec<u64> = records.iter().filter(|last| last.event == SKIPPED).map(|last| last.last).collect();
        records.retain(|last| !skipped.contains(&last.last));
        Self(records)
    }

    fn last(&self, wanted: impl Fn(&Last) -> bool) -> u64 {
        self.0.iter().filter(|last| wanted(last)).map(|last| last.last).max().unwrap_or(0)
    }

    /// Which way a migration in several parts was going when it stopped between them.
    ///
    /// Between two parts the ledger looks the same in both directions, and what somebody has settled looks like either.
    /// But a way back begins only where the whole migration was there, and a way there begins with its first part.
    pub fn direction(&self, migration: &DjangoMigration) -> Direction {
        let first = migration.names().into_iter().next();
        let whole = self.last(|l| l.migration == migration.id && l.event == "applied");
        let start =
            self.last(|l| Some(&l.migration) == first.as_ref() && (l.event == "applied" || l.is_step(Direction::Up)));
        if whole > start { Direction::Down } else { Direction::Up }
    }

    /// Whether the migrations that this one replaces were taken back after it was written down in their place. Code from
    /// before the squash does that.
    pub fn is_undone(&self, migration: &DjangoMigration) -> bool {
        let applied = self.last(|l| l.migration == migration.id && l.event == "applied");
        let gone = self.last(|l| l.is_step(Direction::Down) && migration.replaces(&l.migration));
        applied > 0 && gone > applied
    }

    /// Whether this one was taken back after those that it replaces were applied, so that these are gone with it.
    pub fn has_taken_back_what_it_replaces(&self, migration: &DjangoMigration) -> bool {
        let gone = self.last(|l| l.migration == migration.id && l.event == "reverted");
        gone > self.last(|l| l.event == "applied" && migration.replaces(&l.migration))
    }

    /// Whether a migration that this project has came after `stranger`, in the same app. Code that is older than the
    /// ledger does not know the newest ones.
    pub fn is_left_over(&self, stranger: &str, known: &[DjangoMigration]) -> bool {
        let app = |id: &str| id.split_once('/').map(|(app, _)| app.to_owned());
        let its = self.last(|l| l.migration == stranger && l.event == "applied");
        let mut same_app = known.iter().filter(|m| app(&m.id) == app(stranger));
        same_app.any(|m| self.last(|l| l.migration == m.id && l.event == "applied") > its)
    }
}

/// What all the hosts answer that do.
async fn everywhere(target: &Target, query: &Query) -> Result<Vec<Last>> {
    let (mut found, mut is_known, mut failed) = (Vec::new(), false, None);
    for node in &target.nodes {
        match target.sql.query(node, query).await.and_then(Rows::decode::<Last>) {
            Ok(rows) => {
                is_known = true;
                found.extend(rows);
            }
            Err(error) => failed = Some(error),
        }
    }
    match failed {
        Some(error) if !is_known => Err(error),
        _ => Ok(found),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(records: &[(&str, &str, &str)]) -> Order {
        let rows = records.iter().zip(1..).map(|((migration, event, direction), seq)| Last {
            migration: (*migration).into(),
            event: (*event).into(),
            direction: (*direction).into(),
            last: seq,
        });
        Order(rows.collect())
    }

    fn migration(json: &str) -> DjangoMigration {
        serde_json::from_str(json).unwrap()
    }

    const CODE: &str = r#"{"id": "s/1", "file": "", "requires": [], "parts": [
        {"sql": {"up": "SELECT 1", "down": null}}, {"python": {"title": "fill", "idempotent": false}}]}"#;

    const UP: [(&str, &str, &str); 6] = [
        ("s/1#1", "intent", "up"),
        ("s/1#1", "done", "up"),
        ("s/1#1", "applied", "up"),
        ("s/1#2:begun", "applied", "up"),
        ("s/1#2", "applied", "up"),
        ("s/1", "applied", "up"),
    ];
    const DOWN: [(&str, &str, &str); 2] = [("s/1", "done", "down"), ("s/1", "reverted", "down")];

    #[test]
    fn the_way_back_begins_where_all_of_it_was_there() {
        let code = migration(CODE);
        let way = |parts: &[&[(&str, &str, &str)]]| order(&parts.concat()).direction(&code);
        assert_eq!(way(&[&UP[..4]]), Direction::Up);
        // Nobody saw the end of the code, and somebody has said that it did not run.
        assert_eq!(way(&[&UP[..4], &[("s/1#2:begun", "reverted", "down")]]), Direction::Up);
        assert_eq!(way(&[&UP, &DOWN]), Direction::Down);
        assert_eq!(way(&[&UP, &DOWN, &[("s/1#2", "applied", "up")]]), Direction::Down);
        // All the way back, and up again.
        let gone = [("s/1#2", "reverted", "down"), ("s/1#2:begun", "reverted", "down"), ("s/1#1", "reverted", "down")];
        assert_eq!(way(&[&UP, &DOWN, &gone, &UP[..1]]), Direction::Up);
        assert_eq!(way(&[&UP, &DOWN, &gone, &UP[..4]]), Direction::Up);
    }

    #[test]
    fn the_last_word_about_a_squashed_migration_counts() {
        let squashed = migration(
            r#"{"id": "s/1_squashed_2", "file": "", "requires": [], "replaces": [{"id": "s/1"}, {"id": "s/2"}], "parts": []}"#,
        );
        let old = [("s/1", "applied", "up"), ("s/2", "applied", "up")];
        let new = [("s/1_squashed_2", "applied", "up")];
        let of = |parts: &[&[(&str, &str, &str)]]| {
            let order = order(&parts.concat());
            (order.is_undone(&squashed), order.has_taken_back_what_it_replaces(&squashed))
        };
        assert_eq!(of(&[&old]), (false, false));
        assert_eq!(of(&[&old, &new]), (false, false));
        // By code from before the squash, also if a part with Python code is the first to go.
        assert_eq!(of(&[&old, &new, &[("s/2#3", "done", "down")]]), (true, false));
        assert_eq!(of(&[&old, &new, &[("s/1_squashed_2", "reverted", "down")]]), (false, true));
        // Somebody has tidied up.
        assert_eq!(of(&[&old, &new, &[("s/2", "reverted", "down")]]), (false, false));
    }

    #[test]
    fn a_number_that_was_passed_over_says_nothing() {
        let code = migration(CODE);
        let mut records = order(&[&UP[..], &DOWN[..]].concat()).0;
        assert_eq!(Order::of(records.clone()).direction(&code), Direction::Down);
        // The way back never began: the end of the way there, record 6, was written by nobody who had the lock.
        records.push(Last { migration: String::new(), event: SKIPPED.into(), direction: String::new(), last: 6 });
        assert_eq!(Order::of(records).direction(&code), Direction::Up);
    }

    #[test]
    fn what_came_before_the_newest_is_left_over() {
        let known = [migration(r#"{"id": "s/1_squashed_2", "file": "", "requires": [], "parts": []}"#)];
        let order = order(&[("s/2", "applied", "up"), ("s/1_squashed_2", "applied", "up"), ("s/3", "applied", "up")]);
        assert!(order.is_left_over("s/2", &known));
        assert!(!order.is_left_over("s/3", &known));
        assert!(!order.is_left_over("t/1", &known));
    }
}
