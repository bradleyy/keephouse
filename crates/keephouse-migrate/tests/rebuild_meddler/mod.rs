//! Somebody who gets in the way of a rebuild at a chosen moment.
#![allow(dead_code, clippy::unwrap_used, reason = "shared by several test binaries")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use keephouse_core::sql::{Query, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::Request;
use keephouse_migrate::report::Event;

use tokio::sync::Notify;

use crate::common::{Scene, Verdict, When, node, record, tap, text};

/// The point before the tables change places at which everything is copied.
pub const COPIED: &str = "MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1";

/// The moment when everything is copied and the tables are about to change places.
pub const SWAPPING: &str = r#""note":"swapping""#;

/// Tables whose merges a rebuild holds back.
pub const LIMITED: &str = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND match(engine_full, '_to_merge|merges_with_ttl|max_parts')";

/// What comes of the work on this way to the servers, while somebody does something right before a statement or an entry
/// of the ledger with this text is sent for the nth time. `None` if the program died there.
pub async fn meddled<T>(
    sql: Arc<dyn Sql>,
    at: (&'static str, usize),
    does: Vec<(Node, String)>,
    dies: Option<When>,
    work: impl AsyncFnOnce(Arc<dyn Sql>) -> T,
) -> Option<T> {
    let (sought, times) = at;
    let (seen, died) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
    let (count, dead, way) = (seen.clone(), died.clone(), sql.clone());
    let tapped = tap(sql, move |to, query| {
        let detail = record(query).and_then(|r| r["detail"].as_str().map(str::to_owned)).unwrap_or_default();
        let is_it = text(query).contains(sought) || detail.contains(sought);
        if !is_it || count.fetch_add(1, Ordering::SeqCst) + 1 != times {
            return Verdict::Passes;
        }
        let (way, dead, does, to, query) = (way.clone(), dead.clone(), does.clone(), to.clone(), query.clone());
        Verdict::Waits(Box::pin(async move {
            for (node, sql) in &does {
                let query = Query::new(sql).setting("alter_sync", 2).setting("mutations_sync", 0);
                way.execute(node, &query).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            if let Some(when) = dies {
                if when == When::After {
                    way.execute(&to, &query).await.unwrap();
                }
                dead.notify_one();
                std::future::pending::<()>().await;
            }
        }))
    });
    let done = tokio::select! {
        done = work(tapped) => Some(done),
        () = died.notified() => None,
    };
    assert!(seen.load(Ordering::SeqCst) >= times, "it never came to this");
    done
}

/// Apply everything while somebody meddles on hosts of the cluster. `None` if the program died there.
pub async fn meddle(
    scene: &Scene,
    at: (&'static str, usize),
    does: &[(usize, &str)],
    dies: Option<When>,
) -> Option<Result<Vec<String>>> {
    let does = does.iter().map(|(host, sql)| (node(&format!("ch{host}")), (*sql).to_owned())).collect();
    meddled(Arc::new(scene.wire()), at, does, dies, async |sql| apply(scene, sql).await).await
}

/// Apply everything over this way to the servers.
pub async fn apply(scene: &Scene, sql: Arc<dyn Sql>) -> Result<Vec<String>> {
    scene.engine_with(scene.target(sql), scene.options()).await.apply(&scene.set(), &Request::default(), None).await
}

/// Apply until it works. The ledger gives up on a host that was away only after a while.
pub async fn apply_at_last(scene: &Scene) {
    for tries in 0.. {
        let Err(error) = scene.apply().await else { return };
        assert!(tries < 10 && !matches!(error, Error::Other(_)), "{error}");
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    }
}

pub fn rule(answer: Result<Vec<String>>) -> String {
    match answer {
        Err(Error::Halted { refusals, .. } | Error::Refused(refusals)) => refusals[0].rule.clone(),
        other => panic!("{other:?}"),
    }
}

/// What the program said while it worked.
pub fn said(scene: &Scene) -> Vec<String> {
    let events = scene.events.lock().unwrap();
    let said = events.iter().filter_map(|event| match event {
        Event::StepWaiting { reason, .. } | Event::Warning { message: reason } => Some(reason.clone()),
        _ => None,
    });
    said.collect()
}

/// The table next to `t` whose name begins with this.
pub async fn table_like(scene: &Scene, start: &str) -> String {
    let sql = format!(
        "SELECT any(name) FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '{start}')"
    );
    scene.ask(&sql).await[0].as_str().unwrap().to_owned()
}
