//! What the tests of [`crate::replace`] and [`crate::scale`] about versions share.

use std::collections::BTreeMap;
use std::sync::Mutex;

use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::sql::Rows;
use keephouse_core::{ClusterName, NodeId, Topology};
use keephouse_testkit::SimCluster;
use keephouse_testkit::state::File;
use serde_json::json;

use super::*;
use crate::roll::pin::loose_settings;

pub(crate) const BEFORE: &str = "26.3.84.3";
pub(crate) const NOW: &str = "26.8.74.6";
pub(crate) const KEEPER_PIN: &str = "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml";

/// A provider whose machines run what their image has, as on `kh local`. An upgrade leaves the image of a node as it
/// was.
pub(crate) struct Images {
    pub sim: SimCluster,
    /// The images that were made on demand.
    pub built: Mutex<Vec<String>>,
}

impl Images {
    /// All nodes were made with the older version, and run by now what `sim` says.
    pub fn from_before(sim: &SimCluster) -> Self {
        sim.with(|state| state.machines.iter_mut().for_each(|machine| machine.image = format!("node:{BEFORE}")));
        Self { sim: sim.clone(), built: Mutex::default() }
    }

    /// Another run of `kh` with the same provider.
    pub fn seen_by(&self, caller: &SimCluster) -> Self {
        Self { sim: caller.clone(), built: Mutex::new(self.built.lock().unwrap().clone()) }
    }

    pub fn cx(self: &std::sync::Arc<Self>) -> OpCx {
        OpCx { cloud: self.clone(), ..self.sim.op_cx() }
    }
}

#[async_trait]
impl Cloud for Images {
    async fn image_for(&self, like: &NodeId, version: &str) -> Result<Option<String>> {
        let wanted = format!("node:{version}");
        let mut built = self.built.lock().unwrap();
        if self.sim.node(like.as_str()).image.as_ref() != Some(&wanted) && !built.contains(&wanted) {
            built.push(wanted.clone());
        }
        Ok(Some(wanted))
    }

    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        let node = self.sim.launch(request).await?;
        let version = node.image.as_deref().and_then(|image| image.strip_prefix("node:")).unwrap();
        self.sim.with(|state| state.machine_mut(node.id.as_str()).clickhouse.version = version.into());
        Ok(node)
    }

    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        self.sim.topology(cluster).await
    }
    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        self.sim.mirror_blockers(id).await
    }
    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        self.sim.wait_ready(id, timeout).await
    }
    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        self.sim.set_tags(id, tags).await
    }
    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        self.sim.traffic(id).await
    }
    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.sim.detach_traffic(id, timeout).await
    }
    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.sim.attach_traffic(id, timeout).await
    }
    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        self.sim.point_name(host, id).await
    }
    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.sim.stop(id, timeout).await
    }
    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        self.sim.detach_disk(id, disk, timeout).await
    }
    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        self.sim.attach_disk(id, disk, timeout).await
    }
    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        self.sim.terminate(permit).await
    }
}

/// Another version than the one that was launched is on the new machine.
pub(crate) fn has_the_older_one(sim: &SimCluster) {
    sim.with(|state| {
        let new = state.machines.iter_mut().rfind(|machine| machine.request.is_some()).unwrap();
        new.clickhouse.version = BEFORE.into();
    });
}

/// The newest machine that an operation launched.
pub(crate) fn launched(sim: &SimCluster) -> Node {
    sim.with(|state| state.machines.iter().rfind(|machine| machine.request.is_some()).unwrap().node())
}

/// The servers were upgraded, and nobody has finished that yet. A server follows its pin when that was there before its
/// start: on a new machine with its own disk only after another one. The fact `deaf` keeps it from doing so.
pub(crate) fn not_finished(sim: &SimCluster) {
    let line = (26, 3);
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.is_live() && m.has_role(Role::Server)) {
            let version = machine.clickhouse.version.parse().unwrap();
            let file = compatibility_pin("26.3.0.0".parse().unwrap(), "default", false, version);
            let file = File { contents: file.contents.into(), mode: file.mode, owner: file.owner.into() };
            machine.files.insert(PIN_PATH.into(), file);
        }
    });
    sim.on_sql(&loose_settings(line), |ask, _| {
        let machine = ask.machine();
        let fact = |name: &str| machine.files.contains_key(&format!("/sim/{name}"));
        let started_later = !machine.request.as_ref().is_some_and(|r| r.new_data_disk) || fact("started-again");
        let follows = machine.files.contains_key(PIN_PATH) && started_later && !fact("deaf");
        let columns = vec!["total".into(), "loose".into()];
        Ok(Rows { columns, rows: vec![vec![json!(9), json!(if follows { 0 } else { 9 })]] })
    });
    sim.on_script(RESTART_LABEL, |ask, script| {
        assert_eq!(script.body.trim(), "systemctl restart clickhouse-server");
        let file = File { contents: "yes".into(), mode: 0o644, owner: "root:root".into() };
        ask.machine_mut().files.insert("/sim/started-again".into(), file);
        Ok(keephouse_core::exec::Output { status: 0, stdout: String::new(), stderr: String::new(), truncated: false })
    });
}

/// An upgrade writes this before a new Keeper starts beside old ones.
pub(crate) fn pin_new_keepers(sim: &SimCluster) {
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(Role::Keeper) && m.clickhouse.version == NOW) {
            let file = File { contents: "pin".into(), mode: 0o400, owner: "clickhouse:clickhouse".into() };
            machine.files.insert(KEEPER_PIN.into(), file);
        }
    });
}

/// The new server was started once more with the pin, and never with data on it.
pub(crate) fn follows_the_pin(sim: &SimCluster) {
    let new = launched(sim);
    let file = |id: &str| sim.with(|state| state.machine(id).files[PIN_PATH].clone());
    assert!(file(new.id.as_str()) == file("i-0002"), "the file is not that of the others");
    let journal = sim.journal();
    let on_new = |text: &str| journal.0.iter().filter(|call| call.to_string().contains(text)).count();
    let own_disk = sim.with(|state| state.machine(new.id.as_str()).request.as_ref().unwrap().new_data_disk);
    assert_eq!(on_new(RESTART_LABEL), usize::from(own_disk), "{journal}");
}

#[test]
fn the_line_of_a_pin_is_read_from_its_file() {
    let version: Version = NOW.parse().unwrap();
    let pin = compatibility_pin("26.3.0.0".parse().unwrap(), "default", true, version);
    assert_eq!(pinned_line(&pin.contents), Some((26, 3)));
    for other in ["", "<clickhouse/>", "<compatibility></compatibility>", "<compatibility>new</compatibility>"] {
        assert_eq!(pinned_line(other), None, "{other}");
    }
}
