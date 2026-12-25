//! A machine in a container, and the Keeper that it joins.

use std::time::Duration;

use jiff::Timestamp;
use keephouse_bootstrap::{DISK_REPORT, Layout, NodeSpec, Progress, format_permit, progress_script, resume_script};
use keephouse_core::exec::Output;
use keephouse_core::{DataDisk, DiskKind, NodeId};

use crate::common::docker::{Container, Network, PREFIX, docker, keep, machine_image, wait};
use crate::common::{member, new_nodes, server};

pub const INSTANCE: &str = "i-0123456789abcdef0";
/// Looks at process names only.
pub const SERVER_RUNS: &str = "pgrep 'clickhouse-(serv|watch)'";
/// Whether the machine's own Keeper has a quorum. An open port alone does not say so.
pub const KEEPER_SERVES: &str = "exec 3<>/dev/tcp/127.0.0.1/9181 && printf srvr >&3 && timeout 5 cat <&3 | grep Mode:";
pub const SETUP: Duration = Duration::from_secs(900);
pub const BOOT: Duration = Duration::from_secs(180);

pub struct Machine {
    pub container: Container,
    host: String,
    volume: String,
}

impl Drop for Machine {
    fn drop(&mut self) {
        if keep() {
            return;
        }
        // Loop devices belong to the host and would stay.
        self.container.run("systemctl stop keephouse-node-install clickhouse-server keephouse-data-volume; umount /var/lib/clickhouse; for d in /dev/nvme*; do losetup -d \"$(readlink \"$d\")\"; done", "");
        let _ = std::process::Command::new("docker").args(["rm", "-f", "-v", &self.container.name]).output();
        let _ = std::process::Command::new("docker").args(["volume", "rm", &self.volume]).output();
    }
}

impl Machine {
    /// Launch a machine with a new disk. As in EC2, it is a blank system with an instance id.
    pub fn launch(name: &str, distro: &str, network: &Network, host: &str) -> Self {
        let volume = format!("{PREFIX}{name}");
        docker(["volume", "create", &volume]);
        let images = format!("{volume}:/images");
        let container = Container::create(
            name,
            &[
                "--privileged",
                "--cgroupns=private",
                "--tmpfs=/run",
                "--tmpfs=/tmp",
                "--stop-signal=SIGRTMIN+3",
                "--stop-timeout=150",
                "--network",
                &network.0,
                "--network-alias",
                host,
                "--hostname",
                host,
                "--add-host=ssm.eu-west-1.amazonaws.com:127.0.0.2",
                "-v",
                &images,
            ],
            &machine_image(distro),
            &["/test/init"],
        );
        let machine = Self { container, volume, host: host.into() };
        machine.container.start();
        machine.is_up();
        machine.disks(&["nvme1n1 vol0new"]);
        let names = new_nodes();
        let parameters = format!(
            r#"{{"{}": "inter<&\"'secret", "{}": "cluster<secret"}}"#,
            names.interserver_password, names.cluster_secret
        );
        let write = format!(
            "mkdir -p /var/lib/cloud/data && echo {INSTANCE} >/var/lib/cloud/data/instance-id && cat >/test/parameters.json"
        );
        assert!(machine.container.run(&write, &parameters).status.success());
        machine
    }

    /// Run a script the way cloud-init does, with its output in the same log.
    pub fn in_background(&self, script: &str) {
        let put =
            "cat >/root/job; systemd-run -q --collect bash -c 'bash /root/job >>/var/log/cloud-init-output.log 2>&1'";
        assert!(self.container.run(put, script).status.success());
    }

    pub fn resume(&self) {
        self.sh(&resume_script().body);
    }

    /// Let the machine format its new disk.
    pub fn permit(&self) {
        let made = Timestamp::now();
        let disk = DataDisk {
            id: "vol-0new".into(),
            kind: DiskKind::Network,
            dies_with_node: false,
            created_at: Some(made),
            from_snapshot: Some(false),
        };
        let began = made - Duration::from_secs(60);
        self.container.put(&format_permit(&NodeId::new(INSTANCE), &disk, began).unwrap());
    }

    pub fn runs(&self, unit: &str) {
        let state = self.sh(&format!("systemctl is-enabled {unit}; systemctl is-active {unit}"));
        assert_eq!(state, "enabled\nactive", "{unit}");
    }

    pub fn sh(&self, script: &str) -> String {
        self.container.sh(script)
    }

    /// What lsblk will show: the root disk, and these disks as "name serial".
    pub fn disks(&self, disks: &[&str]) {
        let mut table = String::from("/dev/nvme0n1|disk||Amazon Elastic Block Store|vol0root|8589934592|/\n");
        for disk in disks {
            let (name, serial) = disk.split_once(' ').unwrap();
            table += &format!("/dev/{name}|disk||Amazon Elastic Block Store|{serial}|21474836480|\n");
        }
        assert!(self.container.run("cat >/test/disks", &table).status.success());
    }

    /// It takes commands. The boot itself may go on: it does until the data disk is there.
    pub fn is_up(&self) {
        wait("systemd", BOOT, || {
            self.container.succeeds("systemctl is-active basic.target && systemctl is-active mock-aws")
        });
    }

    pub fn reboot(&self) {
        docker(["restart", "-t", "150", &self.container.name]);
        self.is_up();
    }

    pub fn progress(&self) -> Progress {
        let answer = self.container.run(&progress_script().body, "");
        Progress::parse(&Output {
            status: answer.status.code().unwrap(),
            stdout: String::from_utf8(answer.stdout).unwrap(),
            stderr: String::new(),
            truncated: false,
        })
        .unwrap()
    }

    pub fn log(&self) -> String {
        self.sh("tail -n 60 /var/log/cloud-init-output.log; journalctl -u 'clickhouse*' -u 'keephouse*' -n 30 --no-pager -o cat")
    }

    pub fn wait_for(&self, wanted: &Progress) {
        wait(&format!("{wanted:?}"), SETUP, || {
            let progress = self.progress();
            assert!(!matches!(progress, Progress::Failed(_)), "{progress:?}\n{}", self.log());
            progress == *wanted
        });
    }

    /// Wait until the installation has failed for this reason.
    pub fn fails_with(&self, reason: &str) {
        wait(&format!("the failure `{reason}`"), SETUP, || match self.progress() {
            Progress::Failed(why) => {
                assert!(why.contains(reason), "{why}\n{}", self.log());
                true
            }
            progress => {
                assert_ne!(progress, Progress::Done);
                false
            }
        });
    }

    pub fn report(&self) -> String {
        self.sh(&format!("cat {DISK_REPORT} 2>/dev/null || true"))
    }

    pub fn answers(&self) -> bool {
        self.container.sql("SELECT 1").is_ok()
    }

    /// ClickHouse is down and has left nothing on the root disk.
    pub fn never_started(&self) {
        assert!(!self.container.succeeds(SERVER_RUNS), "ClickHouse runs without its disk");
        assert_eq!(self.sh("find /var/lib/clickhouse -mindepth 1 | head"), "", "files on the root disk");
    }
}

/// A new machine, and the Keeper it joins. Dropped in this order.
pub struct Lab {
    pub machine: Machine,
    pub k1: Container,
    _network: Network,
}

impl Lab {
    /// Launch the node that `spec` describes and give it its user data, as cloud-init does.
    pub fn new(name: &str, distro: &str, spec: &NodeSpec) -> Self {
        let network = Network::new(name);
        // The Keeper that exists already, alone.
        let options = ["--network", &network.0, "--network-alias", "k1", "--hostname", "k1", "--entrypoint", "bash"];
        let k1 = Container::create(
            &format!("{name}-k1"),
            &options,
            "clickhouse/clickhouse-server:26.8.74.6",
            &[
                "-c",
                "mkdir -p /var/log/clickhouse-keeper && exec clickhouse keeper --config-file=/etc/clickhouse-keeper/keeper_config.xml",
            ],
        );
        let existing = NodeSpec { host: "k1".into(), server: None, keeper_id: Some(1), ..spec.clone() };
        let mut k1_files = existing.files().unwrap();
        k1_files.retain(|file| file.path.ends_with("/keeper_config.d/10-keephouse.xml"));
        k1_files.push(Layout::new("main", &[server("ch1", "1")], &[member(1, "k1")]).unwrap().keeper_file());
        k1.copy(&k1_files);
        k1.start();

        let machine = Machine::launch(name, distro, &network, &spec.host);
        assert_eq!(machine.progress(), Progress::NotRunning);
        let user_data = spec.user_data().unwrap();
        assert!(
            machine.container.run("cat >/root/user-data && chmod 700 /root/user-data", &user_data).status.success()
        );
        Self { machine, k1, _network: network }
    }

    /// The new Keeper serves nobody until it is added, and formed no ensemble of its own.
    pub fn join_keeper(&self) {
        let Self { machine, k1, .. } = self;
        let keeper = |query: &str| k1.sh(&format!("clickhouse keeper-client -h 127.0.0.1 -p 9181 -q \"{query}\" 2>&1"));
        let member = format!("server.2={}:9234;participant", machine.host);
        assert!(!keeper("get '/keeper/config'").contains(&member));
        assert!(!machine.container.succeeds(KEEPER_SERVES), "the joining Keeper has a quorum without being a member");
        keeper(&format!("reconfig add '{member};1'"));
        wait("the new Keeper to follow", BOOT, || machine.container.succeeds(KEEPER_SERVES));
        assert!(keeper("get '/keeper/config'").contains(&member));
    }
}
