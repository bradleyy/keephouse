//! The files a new ClickHouse node needs, for Ubuntu 24.04 and Amazon Linux 2023 on x86 and arm64.
//!
//! [`NodeSpec::files`] lists them and [`NodeSpec::user_data`] packs them into one script for EC2. For
//! nodes that already run, [`Layout`] renders the lists that change with the cluster, and
//! [`compatibility_pin`] and [`keeper_compatibility_pin`] what an upgrade needs. Nothing here talks to a machine.
//!
//! # From launch to running node
//!
//! 1. Launch the machine with [`NodeSpec::user_data`]. It installs the exact version and starts Keeper. A
//!    reboot in the middle does no harm.
//! 2. For [`Disk::New`], write the [`format_permit`] as soon as the machine takes commands and the provider
//!    lists its disk. For [`Disk::Existing`], wait for [`Progress::WaitingForDisk`], and only then take the
//!    disk from the old node. The new one waits for 15 minutes, then it reports a failure; [`resume_script`]
//!    makes it look again.
//! 3. Follow [`progress_script`] until [`Progress::Done`]. After [`Progress::Failed`], repair the cause
//!    and run [`resume_script`]. A server that found no Keeper quorum also counts as failed, although
//!    systemd keeps trying to start it.
//! 4. A new Keeper member still has to be added to the ensemble. An open port does not mean that this has
//!    happened: after three minutes a member that nobody added opens port 9181 too, and serves nobody. Only
//!    `/keeper/config` on an existing member tells.
//!
//! # What to know before using it for an existing cluster
//!
//! The other nodes must agree with these files: the names of the cluster and the secrets, ports 8123,
//! 9000, 9009, 9181 and 9234 without TLS, users in Keeper under `/clickhouse/access`, and
//! `ON CLUSTER` queries under `/clickhouse/task_queue/ddl`. Settings, users and certificates that were
//! added to other nodes by hand are not known here and have to be copied.
//!
//! New nodes give `clickhouse` the user id 9000. A disk that comes from a node with another id is adapted,
//! see [`Disk::Existing`]. An image that has ClickHouse installed keeps the user id it has. When it has another
//! version than the [`NodeSpec`], that is changed as long as the image has no data, and otherwise the installation fails.
//!
//! Keeper has no passwords. Whoever reaches port 9181 or 9234 can make themselves an administrator of
//! ClickHouse, so the security group must open them to the cluster's own nodes only.
//!
//! The packaged account `default` is removed. Dictionaries that read a local table without naming a
//! user relied on it.

mod config;
mod disk;
mod file;
mod layout;
mod progress;
mod quote;
mod spec;
mod user_data;
mod version;

pub use config::{
    ADMIN_CLIENT_CONFIG, ADMIN_HTTP_PORT, ADMIN_TCP_PORT, ADMIN_USER, OLD_JOINS, RENAMED_JOIN, compatibility_pin,
    keeper_compatibility_pin, secrets_file,
};
pub use disk::{Disk, format_permit};
pub use file::NodeFile;
pub use layout::{KEEPER_PORT, Layout};
pub use progress::{DISK_REPORT, Progress, progress_script, resume_script};
pub use spec::{NodeSpec, ServerSpec};
pub use version::Version;
