//! Dictionaries that do not load.

use keephouse_core::Result;
use keephouse_core::check::{Looked, Severity};
use serde::Deserialize;

use super::facts::At;
use crate::Gaps;
use crate::common::{ago, finding};
use keephouse_core::text::brief;

pub(super) async fn dictionaries(at: At<'_>) -> Result<Looked> {
    #[derive(Deserialize)]
    struct Allowed {
        result: u8,
    }
    #[derive(Deserialize)]
    struct Dictionary {
        subject: String,
        usable: bool,
        all: u64,
        /// `None` when it never loaded.
        loaded_secs_ago: Option<u64>,
        error: String,
    }
    let tables = at.tables().await?;
    // SHOW DICTIONARIES is a right of its own: without it the list is empty, and SHOW TABLES does not give it.
    let allowed: Vec<Allowed> = at.rows("CHECK GRANT SHOW DICTIONARIES ON *.*").await?;
    // One that is not loaded and has no error waits for its first use.
    let failing: Vec<Dictionary> = at
        .rows(format!(
            "SELECT if(database = '', name, concat(database, '.', name)) AS subject,
                toBool(status IN ('LOADED', 'LOADED_AND_RELOADING')) AS usable,
                if(last_successful_update_time > 0,
                    toUInt64(greatest(dateDiff('second', last_successful_update_time, now()), 0)), NULL) AS loaded_secs_ago,
                substring(last_exception, 1, 1000) AS error, count() OVER () AS all
            FROM system.dictionaries WHERE last_exception != '' AND (database = '' OR {})
            ORDER BY usable, subject LIMIT 50",
            tables.readable
        ))
        .await?;
    let findings = failing.iter().map(|dictionary| {
        let evidence = vec![
            match dictionary.loaded_secs_ago {
                Some(secs) => format!("last loaded {} ago", ago(secs)),
                None => "never loaded since the server started".into(),
            },
            brief(&dictionary.error),
        ];
        let (severity, message) = if dictionary.usable {
            (Severity::Warning, "a dictionary no longer updates; queries get old values")
        } else {
            (Severity::Critical, "a dictionary does not load; every query that uses it fails")
        };
        let fix = "Repair its source, which the error names, then run SYSTEM RELOAD DICTIONARY for it";
        finding(severity, at.about(&dictionary.subject), message, evidence, fix)
    });
    let mut findings: Vec<_> = findings.collect();
    at.note_more(&mut findings, failing.len(), failing.first().map_or(0, |one| one.all));
    if allowed.first().is_some_and(|allowed| allowed.result == 1) {
        return Ok(at.seen(&tables, findings));
    }
    let mut gaps = Gaps::default();
    let reason = "the ClickHouse user that kh uses may not see dictionaries; run GRANT SHOW ON *.* TO that user";
    gaps.add(&at.node.name, reason);
    Ok(gaps.finish(findings))
}
