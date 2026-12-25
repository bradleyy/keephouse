//! Starting ClickHouse on a copy of the real configuration before the real server is stopped.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::literal;
use keephouse_core::text::brief;
use keephouse_core::{Node, Refusal, Result};

use super::empty::write_note;
use super::pin::{PIN_PATH, loose_settings};
use super::{MINUTE, said};
use crate::steps::Target;

pub(super) const LABEL: &str = "start ClickHouse on a copy of the configuration";
pub(super) const CHECKSUM_LABEL: &str = "look which configuration was tried";

/// The compatibility pin in the configuration that is tried.
pub(super) enum PinFile {
    /// As it is on the machine, or not there.
    Keep,
    Drop,
    /// With these contents, which will be written before the server starts.
    Write(String),
}

/// A server that does not take its configuration, or a version that does not take it any more, shows
/// that only when it starts. So it is started once beside the real one, without network and data.
pub(super) struct Trial {
    id: String,
    target: Target,
    version: Version,
    profile: String,
    pin: PinFile,
    /// The release line that tables have to stay compatible with.
    line: Option<(u32, u32)>,
}

impl Trial {
    pub fn new(target: &Target, version: Version, profile: &str, pin: PinFile) -> Self {
        let id = format!("try-{version}:{}", target.name());
        Self { id, target: target.clone(), version, profile: profile.to_owned(), pin, line: None }
    }

    /// Tables have to follow the pin, too.
    #[must_use]
    pub fn proving(mut self, line: (u32, u32)) -> Self {
        self.line = Some(line);
        self
    }

    /// What was tried, and with which configuration. In memory, so a reboot removes it.
    fn note(&self) -> String {
        format!("/run/keephouse/tried-{}", self.version)
    }

    /// Names this trial. Whoever changes the configuration has to try again.
    async fn wanted(&self, cx: &OpCx, node: &Node) -> Result<(String, bool)> {
        let (pin, but) = match &self.pin {
            PinFile::Keep => ("the pin that is there".to_owned(), String::new()),
            PinFile::Drop => ("no pin".to_owned(), format!("! -path {PIN_PATH} ")),
            PinFile::Write(contents) => (format!("pin\n{contents}"), format!("! -path {PIN_PATH} ")),
        };
        let body = format!(
            "find -L /etc/clickhouse-server /etc/metrika.xml /etc/default/clickhouse /etc/default/clickhouse-server \
             /etc/systemd/system/clickhouse-server.service.d -type f {but}-exec sha256sum {{}} + 2>/dev/null | sort | \
             sha256sum | cut -d ' ' -f 1\n"
        );
        let look = Script::new(CHECKSUM_LABEL, format!("{body}cat {} 2>/dev/null\nexit 0\n", self.note()));
        let answer = said(cx, node, &look).await?;
        let (checksum, tried) = answer.split_once('\n').unwrap_or((&answer, ""));
        let line = self.line.map_or_else(String::new, |(major, minor)| format!("proves {major}.{minor}\n"));
        let wanted = format!("{checksum}\n{line}{}", pin.trim());
        let done = tried.trim() == wanted;
        Ok((wanted, done))
    }
}

#[async_trait]
impl Step for Trial {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Try ClickHouse {} with the configuration of {}", self.version, self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(if self.wanted(cx, &node).await?.1 { StepState::Done } else { StepState::Ready })
    }

    fn timeout(&self) -> Duration {
        6 * MINUTE
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let (wanted, _) = self.wanted(cx, &node).await?;
        // The query has quotes of its own. ClickHouse and bash agree on none of them inside of '…'.
        let query = self.line.map_or_else(|| "SELECT 0, '', 0".into(), loose_settings).replace('\'', r"'\''");
        let pin = match &self.pin {
            PinFile::Keep => "keep".into(),
            PinFile::Drop => "drop".into(),
            PinFile::Write(contents) => contents.replace('\'', r"'\''"),
        };
        let profile = literal(&self.profile);
        let setup = format!("version={}\nprofile={profile}\nquery='{query} FORMAT TSV'\npin='{pin}'\n", self.version);
        let script = Script::new(LABEL, setup + include_str!("trial.sh")).with_timeout(5 * MINUTE).with_own_network();
        let verdict = said(cx, &node, &script).await?;

        let (first, answer) = verdict.split_once('\n').unwrap_or((&verdict, ""));
        let (word, reason) = first.split_once(' ').unwrap_or((first, ""));
        let (version, name) = (self.version, &node.name);
        let refusal = match (word, answer.trim_end().split('\t').collect::<Vec<_>>().as_slice()) {
            ("ready", [total, _, loose]) if *total == "0" || *loose == "0" => {
                return write_note(cx, &node, &self.note(), &wanted).await;
            }
            ("ready", [_, examples, _]) => Refusal::new(
                "pin-not-effective",
                format!(
                    "with the configuration of {name}, ClickHouse {version} ignores the compatibility pin, for example \
                     for {examples}"
                ),
            )
            .with_fix("Find out which file overrides `compatibility` in the default profile"),
            ("refused", _) => {
                let reason =
                    format!("ClickHouse {version} does not start with the configuration of {name}: {}", brief(reason));
                Refusal::new("configuration-refused", reason).with_fix(format!(
                    "Correct the files under /etc/clickhouse-server on {name}, then run the command again"
                ))
            }
            ("unanswered", _) => {
                let reason = format!(
                    "ClickHouse {version} starts with the configuration of {name}, and does not answer a query of a new \
                     user there: {}",
                    brief(reason)
                );
                Refusal::new("trial-failed", reason).with_fix("Find out what in the configuration prevents that")
            }
            _ => {
                let reason = format!("nobody knows whether ClickHouse {version} starts on {name}: {}", brief(&verdict));
                let fix = "The trial needs root, systemd and a network namespace of its own";
                Refusal::new("trial-failed", reason).with_fix(fix)
            }
        };
        Err(refusal.into())
    }
}
