//! Notes about machines that are gone. Docker forgets a container at once, while EC2 lists a machine for an
//! hour and knows its launch token for longer. Each note is an empty volume with labels, and stays until the
//! whole cluster goes.

use std::collections::BTreeMap;

use jiff::{SignedDuration, Timestamp};
use keephouse_core::{Node, NodeState, Result};
use serde::Deserialize;
use uuid::Uuid;

use crate::command::docker;
use crate::container::{BASE, Container, REQUEST, Seen, TOKEN, Tags, inspect, other};

/// What the node was, as JSON.
const NODE: &str = "keephouse.local/terminated";
/// How it went.
const END: &str = "keephouse.local/end";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End {
    /// Somebody had a permit to remove it, so nobody misses it.
    Removed,
    /// An accident.
    Lost,
}

impl End {
    fn word(self) -> &'static str {
        match self {
            Self::Removed => "removed",
            Self::Lost => "lost",
        }
    }
}

pub(crate) struct Note {
    pub node: Node,
    pub labels: Tags,
    at: Timestamp,
}

impl Note {
    /// EC2 lists a terminated machine for about an hour.
    pub fn is_recent(&self) -> bool {
        Timestamp::now().duration_since(self.at) < SignedDuration::from_hours(1)
    }

    pub fn removed_after(&self, moment: Timestamp) -> bool {
        self.at > moment && self.labels.get(END).is_some_and(|end| end == End::Removed.word())
    }
}

/// Note what a machine was, right before it goes. If it stays after all, the note means nothing.
pub(crate) async fn write(container: &Container, seen: &Seen, end: End) -> Result<()> {
    let node = Node { state: NodeState::Terminated, address: None, data_disks: None, ..container.node(seen)? };
    let mut labels = vec![
        format!("{BASE}={}", container.base()),
        format!("{NODE}={}", serde_json::to_string(&node).map_err(other)?),
        format!("{END}={}", end.word()),
    ];
    for key in [TOKEN, REQUEST] {
        labels.extend(container.config.labels.get(key).map(|value| format!("{key}={value}")));
    }
    let mut args = vec!["volume", "create"];
    for label in &labels {
        args.extend(["--label", label]);
    }
    // In the order of time, because a machine can outlive a note about it and get another one.
    let name = format!("{}-gone-{}", container.config.hostname, Uuid::now_v7().simple());
    args.push(&name);
    docker(&args).await?;
    Ok(())
}

/// The last note about each machine that has `label`. Read it after the containers: a machine that is there
/// has not gone, whatever a note says.
pub(crate) async fn read(label: &str) -> Result<Vec<Note>> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Volume {
        created_at: Timestamp,
        labels: Tags,
    }
    let filters = ["--filter", &format!("label={NODE}"), "--filter", &format!("label={label}")];
    let names = docker(&[&["volume", "ls", "--quiet"][..], &filters].concat()).await?;
    let mut names: Vec<&str> = names.lines().collect();
    names.sort_unstable();
    let mut last = BTreeMap::new();
    for Volume { created_at: at, labels } in inspect("volume", &names).await? {
        let node: Node = serde_json::from_str(labels.get(NODE).map_or("", String::as_str)).map_err(other)?;
        last.insert(node.id.clone(), Note { node, labels, at });
    }
    Ok(last.into_values().collect())
}
