//! Somebody who gets in the way of a rebuild at a chosen moment.
#![allow(dead_code, clippy::unwrap_used, reason = "shared by several test binaries")]

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::Request;
use keephouse_migrate::report::Event;

use crate::common::{Scene, When, node, record, text};

/// The point before the tables change places at which everything is copied.
pub const COPIED: &str = "MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1";

/// The moment when everything is copied and the tables are about to change places.
pub const SWAPPING: &str = r#""note":"swapping""#;

/// Tables whose merges a rebuild holds back.
pub const LIMITED: &str = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND match(engine_full, '_to_merge|merges_with_ttl|max_parts')";

/// Somebody who does something right before a statement or an entry of the ledger with this text is sent for
/// the nth time.
pub struct Meddler {
    sql: Arc<dyn Sql>,
    at: Mutex<Option<(&'static str, usize)>>,
    does: Vec<(Node, String)>,
    /// The program dies there too.
    dies: Option<When>,
    died: tokio::sync::Notify,
}

impl Meddler {
    pub fn new(
        sql: Arc<dyn Sql>,
        at: (&'static str, usize),
        does: Vec<(Node, String)>,
        dies: Option<When>,
    ) -> Arc<Self> {
        Arc::new(Self { sql, at: Mutex::new(Some(at)), does, dies, died: tokio::sync::Notify::new() })
    }

    /// What comes of this work. `None` if the program died there.
    pub async fn watch<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let done = tokio::select! {
            done = work => Some(done),
            () = self.died.notified() => None,
        };
        assert_eq!(*self.at.lock().unwrap(), None, "it never came to this");
        done
    }
}

#[async_trait]
impl Sql for Meddler {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.sql.query(node, query).await
    }

    async fn execute(&self, to: &Node, query: &Query) -> Result<()> {
        let now = {
            let mut at = self.at.lock().unwrap();
            let detail = record(query).and_then(|r| r["detail"].as_str().map(str::to_owned)).unwrap_or_default();
            if let Some((sought, left)) = at.as_mut()
                && (text(query).contains(*sought) || detail.contains(*sought))
            {
                *left -= 1;
            }
            at.take_if(|(_, left)| *left == 0).is_some()
        };
        if now {
            for (node, sql) in &self.does {
                let query = Query::new(sql).setting("alter_sync", 2).setting("mutations_sync", 0);
                self.sql.execute(node, &query).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            if let Some(when) = self.dies {
                if when == When::After {
                    self.sql.execute(to, query).await.unwrap();
                }
                self.died.notify_one();
                std::future::pending::<()>().await;
            }
        }
        self.sql.execute(to, query).await
    }
}

/// Apply everything while somebody meddles on hosts of the cluster. `None` if the program died there.
pub async fn meddle(
    scene: &Scene,
    at: (&'static str, usize),
    does: &[(usize, &str)],
    dies: Option<When>,
) -> Option<Result<Vec<String>>> {
    let does = does.iter().map(|(host, sql)| (node(&format!("ch{host}")), (*sql).to_owned())).collect();
    let meddler = Meddler::new(Arc::new(scene.wire()), at, does, dies);
    meddler.watch(apply(scene, meddler.clone())).await
}

/// Apply everything over this way to the servers.
pub async fn apply(scene: &Scene, sql: Arc<dyn Sql>) -> Result<Vec<String>> {
    let mut target = scene.target(Arc::new(scene.wire()));
    target.sql = sql;
    scene.engine_with(target, scene.options()).await.apply(&scene.set(), &Request::default(), None).await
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
