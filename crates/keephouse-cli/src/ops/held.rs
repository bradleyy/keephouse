//! The lock of an operation, for a shell that runs the plan itself.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::lease::Lease;
use keephouse_core::plan::OpCx;
use keephouse_core::{Moment, Result};
use keephouse_ops::begin::Begun;

/// The same as [`Begun::execute`] does with the lock: when an operation stays unfinished, its operator hears which
/// servers get no clients because of it.
struct Held {
    begun: Begun,
    is_finished: AtomicBool,
}

pub(super) fn hold(begun: Begun) -> OpCx {
    let OpCx { cluster, clickhouse_cluster, cloud, exec, sql, keeper, lease: _, events, stop } = &begun.cx;
    let cx = OpCx {
        cluster: cluster.clone(),
        clickhouse_cluster: clickhouse_cluster.clone(),
        cloud: cloud.clone(),
        exec: exec.clone(),
        sql: sql.clone(),
        keeper: keeper.clone(),
        lease: begun.cx.lease.clone(),
        events: events.clone(),
        stop: stop.clone(),
    };
    OpCx { lease: Arc::new(Held { begun, is_finished: AtomicBool::new(false) }), ..cx }
}

#[async_trait]
impl Lease for Held {
    async fn renew(&self, step: &str) -> Result<()> {
        self.is_finished.store(false, Ordering::SeqCst);
        self.begun.cx.lease.renew(step).await
    }

    async fn finished(&self) -> Result<()> {
        self.begun.cx.lease.finished().await?;
        self.is_finished.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn release(&self) -> Result<()> {
        if self.is_finished.load(Ordering::SeqCst) {
            return self.begun.cx.lease.release().await;
        }
        // It says itself when it cannot give the lock back.
        self.begun.release().await;
        Ok(())
    }

    fn ttl(&self) -> Duration {
        self.begun.cx.lease.ttl()
    }

    fn renewed_at(&self) -> Option<Moment> {
        self.begun.cx.lease.renewed_at()
    }
}
