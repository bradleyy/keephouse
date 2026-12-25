//! EC2, SSM and secrets for keephouse.
//!
//! [`Aws`] is both the [`Cloud`] and the [`NodeExec`] of a cluster on EC2. Every call reads what it needs
//! from AWS again.
//!
//! What it expects of an account, besides the permissions in `docs/iam.md`:
//!
//! - Machines carry the tags in [`keephouse_core::tags`]. A missing or odd one is an error.
//! - Every disk has the tag `keephouse:cluster`, and every disk except the root disk has the tag
//!   `keephouse:disk`: `data`, or `other` when it holds no ClickHouse or Keeper data. A machine
//!   without any `data` disk needs `other` on its root disk, or else its data disks count as unknown.
//! - Every target group with a machine of the cluster in it has the tag `keephouse:cluster`, or nothing is done
//!   (`untagged-target-group`). Every server is in every one of these groups, with the same ports and the same setting
//!   for zones, and by its id or its first private address (`odd-target`). A group of addresses may belong to another
//!   network (VPC). Without the tag, `kh` does not see it there. A cluster needs no target group: then clients are
//!   never moved, and [`Cloud::traffic`] says so.
//! - Nodes run the SSM agent, and have `bash`, coreutils and `openssl`.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::{ClusterName, Node, NodeId, Refusal, Result, Topology};

mod client;
mod disks;
mod exec;
#[cfg(test)]
mod fake;
mod frame;
mod launch;
mod machine;
mod names;
mod seal;
mod secrets;
#[cfg(test)]
mod tests;
mod traffic;
mod wait;

pub struct Aws {
    ec2: aws_sdk_ec2::Client,
    elb: aws_sdk_elasticloadbalancingv2::Client,
    route53: aws_sdk_route53::Client,
    secrets: aws_sdk_secretsmanager::Client,
    ssm: aws_sdk_ssm::Client,
    /// Name or id of the Route 53 zone with the host names of the nodes.
    dns_zone: Option<String>,
}

impl Aws {
    /// Use the credentials and settings that the AWS command line would use. This does not check them:
    /// wrong ones show up in the first call.
    ///
    /// # Errors
    /// When no region is given or configured.
    pub async fn connect(region: Option<&str>, dns_zone: Option<&str>) -> Result<Self> {
        Ok(Self::new(&client::load(region).await?, dns_zone))
    }

    fn new(config: &aws_config::SdkConfig, dns_zone: Option<&str>) -> Self {
        Self {
            ec2: aws_sdk_ec2::Client::new(config),
            elb: aws_sdk_elasticloadbalancingv2::Client::new(config),
            route53: aws_sdk_route53::Client::new(config),
            secrets: aws_sdk_secretsmanager::Client::new(config),
            ssm: aws_sdk_ssm::Client::new(config),
            dns_zone: dns_zone.map(Into::into),
        }
    }
}

#[async_trait]
impl Cloud for Aws {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        self.read_topology(cluster).await
    }

    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        Ok(launch::blockers(&self.machine(id).await?))
    }

    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        self.launch_copy(request).await
    }

    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        self.wait_until_ready(id, timeout).await
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        self.write_tags(id, tags).await
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        self.read_traffic(id).await
    }

    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.take_out_of_traffic(id, timeout).await
    }

    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.put_into_traffic(id, timeout).await
    }

    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        self.move_name(host, id).await
    }

    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.stop_machine(id, timeout).await
    }

    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        self.take_disk_off(id, disk, timeout).await
    }

    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        self.put_disk_on(id, disk, timeout).await
    }

    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        self.destroy(permit).await
    }
}

#[async_trait]
impl NodeExec for Aws {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        self.run_script(node, script).await
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        self.write_file(node, path, contents, mode, owner).await
    }
}
