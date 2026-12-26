//! What the checks of a node, the checks across machines and `kh status` share.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::Sql;
use keephouse_core::{Error, Node, Result};
use keephouse_server::system::{self, Loading};
use tokio::sync::OnceCell;

/// A finding without its id, which the entry in the list of checks fills in.
pub(crate) fn finding(
    severity: Severity,
    subject: impl Into<String>,
    message: impl Into<String>,
    evidence: Vec<String>,
    fix: impl Into<String>,
) -> Finding {
    let fix = Some(fix.into());
    Finding { check: String::new(), severity, subject: subject.into(), message: message.into(), evidence, fix }
}

/// A duration as people say it.
pub(crate) fn ago(secs: u64) -> String {
    match secs {
        0..120 => format!("{secs} s"),
        120..7200 => format!("{} min", secs / 60),
        7200..172_800 => format!("{} h", secs / 3600),
        _ => format!("{} days", secs / 86400),
    }
}

/// Text as one word for the shell.
pub(crate) fn shell(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// Why lists of tables are not complete when [`system::sees_every_table`] says no.
pub(crate) const HIDES_TABLES: &str = "the ClickHouse user that kh uses may not see every table; run GRANT SHOW ON *.* TO that \
    user, and drop row policies on system tables that apply to it";

/// How the server loaded its tables. An error while it still does: a query on `system.parts` or `system.replicas`
/// would hang until the last one is there.
pub(crate) async fn loaded(sql: &dyn Sql, node: &Node) -> Result<Loading> {
    let loading = system::loading(sql, node).await?;
    if loading.waiting > 0 {
        let message = format!("the server is still loading its tables: {} jobs to go", loading.waiting);
        return Err(Error::Other(message.into()));
    }
    Ok(loading)
}

/// How long an answer is good for. Long enough for the checks of one run, which start together, and too
/// short for a later run to see it.
const FRESH: Duration = Duration::from_secs(10);

type Answer<T> = Arc<OnceCell<Result<Arc<T>, String>>>;

/// The last answers to one question, by node. On a cluster with thousands of tables `system.replicas`
/// costs Keeper a request per table, so the checks must not each read it.
pub(crate) struct Recent<T>(Mutex<BTreeMap<String, (Instant, Answer<T>)>>);

impl<T> Default for Recent<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Recent<T> {
    pub async fn get(&self, key: &str, read: impl Future<Output = Result<T>>) -> Result<Arc<T>> {
        let answer = {
            let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            known.retain(|_, (asked, _)| asked.elapsed() < FRESH);
            known.entry(key.to_owned()).or_insert_with(|| (Instant::now(), Answer::default())).1.clone()
        };
        let answer = answer.get_or_init(|| async { read.await.map(Arc::new).map_err(|e| e.to_string()) }).await;
        answer.clone().map_err(|reason| Error::Other(reason.into()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    #[test]
    fn durations_read_well() {
        assert_eq!([ago(119), ago(120), ago(7200), ago(172_800)], ["119 s", "2 min", "2 h", "2 days"]);
    }

    #[test]
    fn text_stays_one_word_in_the_shell() {
        assert_eq!(shell("it's $(here)"), r"'it'\''s $(here)'");
    }

    #[tokio::test(start_paused = true)]
    async fn one_answer_serves_everybody_who_asks_at_the_time() {
        let recent = Recent::<u32>::default();
        let asked = &AtomicU32::new(0);
        let read = |answer: Result<u32>| async move {
            asked.fetch_add(1, Ordering::Relaxed);
            answer
        };
        assert_eq!(*recent.get("a", read(Ok(1))).await.unwrap(), 1);
        assert_eq!(*recent.get("a", read(Ok(2))).await.unwrap(), 1);
        assert_eq!(*recent.get("b", read(Ok(3))).await.unwrap(), 3);
        assert_eq!(asked.load(Ordering::Relaxed), 2);
        // A failure is shared too, or every check would wait for the same dead query.
        let failed = recent.get("c", read(Err(Error::NotFound("x".into())))).await;
        assert!(failed.is_err() && recent.get("c", read(Ok(4))).await.is_err());
    }
}
