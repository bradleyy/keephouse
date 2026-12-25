//! Whether a server can be given back to its clients once its ports are closed.

use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};

use super::{Target, leaving};
use crate::begin::OperationId;
use crate::observe::{Activity, listeners};

/// Check, before a server is taken out of service, that it could be given back.
///
/// Closed ports open again when the server loads its files again, and keephouse has no other way when
/// it comes in through one of these ports itself. A server that started fine can fail there: it does not
/// see a variable that is new in the environment of its unit.
///
/// It does nothing once a port is closed, because loading the files would let the clients in again.
pub struct CanReload {
    id: String,
    target: Target,
    operation: OperationId,
    has_reloaded: AtomicBool,
}

impl CanReload {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId) -> Self {
        let id = format!("check-reload:{}", target.name());
        Self { id, target, operation: operation.clone(), has_reloaded: AtomicBool::new(false) }
    }
}

#[async_trait]
impl Step for CanReload {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Check that the running ClickHouse on {} can load its configuration files again", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // Within one run only: the files can change before the next.
        if self.has_reloaded.load(Ordering::Relaxed) {
            return Ok(StepState::Done);
        }
        let leaving = match leaving(cx, &self.target, &self.operation).await? {
            Ok(leaving) => leaving,
            Err(state) => return Ok(state),
        };
        if leaving.server.activity != Activity::Running {
            return Ok(StepState::Done);
        }
        let is_drained = listeners(cx.exec.as_ref(), &leaving.node).await?.closed().next().is_some();
        Ok(if is_drained { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        // The server does the same by itself within seconds after a file changes, but keeps the error.
        match cx.sql.execute(&node, &Query::new("SYSTEM RELOAD CONFIG")).await {
            Ok(()) => {
                self.has_reloaded.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(error @ Error::Sql { code: Some(_), .. }) => {
                let reason = format!(
                    "the running ClickHouse on {} cannot load its configuration files again, and without that its \
                     ports might stay closed: {}",
                    node.name,
                    brief(error)
                );
                let fix = "Correct the file. If it takes a value `from_env` that is new, the running server does not \
                           have it: take it out of the file, run `kh restart`, and put it back in. Then run this \
                           command again";
                Err(Refusal::new("reload-fails", reason).with_fix(fix).into())
            }
            Err(error) => Err(error),
        }
    }
}
