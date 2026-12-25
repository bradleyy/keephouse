//! What only the Keeper members need.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Refusal, Result};

use super::{MINUTE, said, wait_until};
use crate::steps::{Target, halt};

/// The first line that writes snapshots which 26.3 cannot read.
pub(crate) const NEW_SNAPSHOTS: (u32, u32) = (26, 8);

/// Proves the version by asking the process. The installed package proves nothing.
pub(super) struct KeeperRuns {
    id: String,
    target: Target,
    version: Version,
}

impl KeeperRuns {
    pub fn new(target: &Target, version: Version) -> Self {
        Self { id: format!("prove-keeper-version:{}", target.name()), target: target.clone(), version }
    }

    async fn runs(&self, cx: &OpCx) -> Result<String> {
        let node = self.target.get(cx).await?;
        Ok(cx.keeper.status(&node).await?.version)
    }
}

#[async_trait]
impl Step for KeeperRuns {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Prove that Keeper on {} runs {}", self.target.name(), self.version)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let fits = self.runs(cx).await.is_ok_and(|version| version == self.version.to_string());
        Ok(if fits { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let runs = wait_until("Keeper to answer", 2 * MINUTE, || async { Ok(Ok(self.runs(cx).await?)) }).await?;
        if runs == self.version.to_string() {
            return Ok(());
        }
        let name = self.target.name();
        let refusal = Refusal::new("wrong-version", format!("Keeper on {name} runs {runs}, not {}", self.version));
        Err(halt(&self.id, refusal.with_fix(format!("Look at `systemctl status clickhouse-keeper` on {name}"))))
    }
}

pub(super) const SNAPSHOT_LABEL: &str = "look at the Keeper snapshots";
pub(super) const TAKE_SNAPSHOT_LABEL: &str = "take a Keeper snapshot";

/// Prints `format` with what the process writes, and `fresh` when the newest snapshot is younger than
/// the pin.
const SNAPSHOT: &str = r#"pin=/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml
port=$(grep -rhoE '<tcp_port>[0-9]+' /etc/clickhouse-keeper | tail -n 1 | grep -oE '[0-9]+')
ask() { exec 3<>"/dev/tcp/127.0.0.1/${port:-9181}" && printf '%s' "$1" >&3 && timeout 10 cat <&3; }
conf=$(ask conf) || exit 1
echo "format $(printf '%s\n' "$conf" | sed -n 's/^write_snapshot_version=//p')"
folder=$(printf '%s\n' "$conf" | sed -n 's/^snapshot_storage_path=//p')
if [ -n "$folder" ] && [ -n "$(find "$folder" -name 'snapshot_*' -newer "$pin" -print -quit)" ]; then echo fresh; fi
"#;

/// A member that runs the new version without the pin has made snapshots that crash an old member as
/// soon as it needs one. Keeper follows the pin without a restart, and one new snapshot replaces the
/// newest of them.
pub(super) struct FreshSnapshot {
    id: String,
    target: Target,
}

impl FreshSnapshot {
    pub fn new(target: &Target) -> Self {
        Self { id: format!("fresh-snapshot:{}", target.name()), target: target.clone() }
    }

    async fn missing(&self, cx: &OpCx) -> Result<Option<String>> {
        let node = self.target.get(cx).await?;
        let answer = said(cx, &node, &Script::new(SNAPSHOT_LABEL, SNAPSHOT)).await?;
        let mut lines = answer.lines();
        Ok(match (lines.next(), lines.next()) {
            (Some("format 6"), Some("fresh")) => None,
            (Some("format 6"), _) => Some("no snapshot is new enough".into()),
            (other, _) => Some(format!("Keeper on {} still has {}", node.name, other.unwrap_or("no format"))),
        })
    }
}

#[async_trait]
impl Step for FreshSnapshot {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Let Keeper on {} write a snapshot that the old version can read", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        12 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(if self.missing(cx).await?.is_none() { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let take = Script::new(TAKE_SNAPSHOT_LABEL, format!("{SNAPSHOT}ask csnp\n"));
        wait_until("a new Keeper snapshot", 10 * MINUTE, || async {
            let missing = self.missing(cx).await?;
            if missing.as_deref() == Some("no snapshot is new enough") {
                let output = cx.exec.run(&node, &take).await?;
                if !output.success() {
                    let stderr = output.stderr.trim().to_owned();
                    return Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr });
                }
            }
            Ok(missing.map_or(Ok(()), Err))
        })
        .await
    }
}
