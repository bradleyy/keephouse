//! What other runs would write into the ledger of ClickHouse, and what our documents say about rights.

use serde_json::{Value, json};

use crate::ClickHouse;

impl ClickHouse {
    /// Write into the ledger of a database as another run would. A number is for one record only, and the token sees to
    /// that. Without it a run that writes at the same moment would keep the number too, and never look at it again.
    pub fn record(&self, database: &str, event: &str, detail: &Value) {
        let of_scope = format!("FROM keephouse.migrations WHERE scope = '{database}'");
        loop {
            let seq = self.sql(database, &format!("SELECT max(seq) + 1 {of_scope}"));
            let insert = format!(
                "INSERT INTO keephouse.migrations SETTINGS insert_deduplicate = 1, deduplicate_insert = 'enable', \
                 async_insert = 0, insert_deduplication_token = 'keephouse/{database}/{seq}' VALUES ('{database}', \
                 {seq}, {seq}, now64(3), 'another', '{event}', '', '', 0, '{detail}')"
            );
            self.sql(database, &insert);
            if self.sql(database, &format!("SELECT run {of_scope} AND seq = {seq}")) == "another" {
                return;
            }
        }
    }

    /// Take the lock as another run would, which says with `direction` what it came for: `up`, `down`, or nothing. A run
    /// that was killed never gives it back, and counts as dead once it was silent for `seconds`.
    pub fn lock_as(&self, database: &str, place: &str, direction: Option<&str>, seconds: u32) {
        let mut lock = json!({"event": "locked", "format": 1, "place": place, "ttl_ms": seconds * 1000});
        if let Some(direction) = direction {
            lock["direction"] = direction.into();
        }
        self.record(database, "locked", &lock);
    }

    pub fn unlock(&self, database: &str) {
        self.record(database, "released", &json!({"event": "released"}));
    }

    pub fn tables(&self, database: &str) -> String {
        let sql = "SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.tables \
                   WHERE database = currentDatabase()";
        self.sql(database, sql)
    }
}

/// Whether a README names the rights that the documentation of the engine names, each below its own title.
#[track_caller]
pub fn documented_rights(readme: &str) {
    let engine = include_str!("../../../../../docs/migrations.md");
    for (here, there) in [
        ("### Rights", "### Rights"),
        ("A rebuild needs", "#### For a rebuild"),
        ("`make` needs", "#### For make"),
        ("`repair` needs", "#### For repair and a full check"),
    ] {
        let mut ours = rights(readme, here, "shop", "migrator");
        // What the migrations themselves need. The engine leaves that to its reader.
        ours.retain(|statement| statement != "GRANT ALL ON shop.* TO migrator");
        assert_eq!(ours, rights(engine, there, "shop", "migrator"), "{here}");
    }
}

/// The first statements below this title of a document, for this database and this user.
#[track_caller]
pub fn rights(document: &str, title: &str, database: &str, user: &str) -> Vec<String> {
    let text = document.split_once(title).unwrap_or_else(|| panic!("no {title}")).1;
    let text = text.split_once("```sql\n").unwrap().1.split_once("```").unwrap().0;
    assert!(text.contains(" ON ") && text.contains("TO migrator"), "{text}");
    let text = text.replace("shop.*", &format!("{database}.*")).replace("migrator", user);
    text.split(';').map(|statement| statement.trim().to_owned()).filter(|statement| !statement.is_empty()).collect()
}
