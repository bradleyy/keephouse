//! What can go wrong before a node is ready: something kills the installation, the image has ClickHouse
//! already, or the disk comes from another machine.

use std::process::Command;

use keephouse_bootstrap::{Disk, NodeSpec, Progress, ServerSpec};

use crate::common::docker::{Container, docker_ok, server_image, wait};
use crate::machine::{BOOT, KEEPER_SERVES, Lab};
use crate::node;

/// Killed while the package manager writes ClickHouse to the disk, after an earlier try had died between
/// making the group and the user.
pub fn killed(distro: &str) {
    let lab = Lab::new(&format!("killed-{distro}"), distro, &NodeSpec { server: None, ..node("k2") });
    let machine = &lab.machine;
    machine.sh("groupadd --gid 9000 clickhouse");
    // Both write a program under another name first.
    let (half_written, broken) = if distro == "ubuntu" {
        (
            "/usr/bin/clickhouse*.dpkg-new",
            "! dpkg-query -W -f '${db:Status-Status}' clickhouse-keeper | grep -qx installed && ls /var/lib/dpkg/updates/*",
        )
    } else {
        ("/usr/bin/clickhouse*;*", "! rpm -q clickhouse-keeper")
    };
    machine.in_background("/root/user-data");
    machine.sh(&format!(
        "timeout 600 bash -c 'until compgen -G \"{half_written}\" >/dev/null; do sleep 0.02; done' && systemctl kill -s KILL keephouse-node-install"
    ));
    machine.fails_with("it was killed");
    assert!(machine.container.succeeds(broken), "the kill came too late to break anything");
    if distro == "ubuntu" {
        // And now unattended-upgrades is at work. It has two locks, one after the other.
        for (lock, seconds) in [("/var/lib/dpkg/lock-frontend", 8), ("/var/cache/apt/archives/lock", 30)] {
            machine.sh(&format!(
                "systemd-run -q --collect python3 -c 'import fcntl, time; file = open(\"{lock}\", \"w\"); fcntl.lockf(file, fcntl.LOCK_EX); time.sleep({seconds})'"
            ));
        }
        machine.sh("sleep 1");
    }
    machine.resume();
    machine.wait_for(&Progress::Done);
    if distro == "ubuntu" {
        assert_eq!(machine.sh("dpkg --audit; apt-mark showhold"), "clickhouse-keeper");
    } else {
        machine.sh("rpm -V --nomtime --nouser --nogroup --nomode clickhouse-keeper");
    }
    assert_eq!(machine.sh("id -u clickhouse; id -g clickhouse"), "9000\n9000");
    lab.join_keeper();
}

/// The image has the right version from the usual instructions, and its Keeper runs with the settings of
/// the package, as an ensemble of its own.
pub fn installed_already(distro: &str) {
    let lab = Lab::new(&format!("image-{distro}"), distro, &NodeSpec { server: None, ..node("k2") });
    let machine = &lab.machine;
    if distro == "ubuntu" {
        machine.sh(
            "export DEBIAN_FRONTEND=noninteractive
             apt-get update -q && apt-get install -yq curl gpg ca-certificates
             curl -fsSL https://packages.clickhouse.com/rpm/lts/repodata/repomd.xml.key | gpg --dearmor -o /usr/share/keyrings/clickhouse-keyring.gpg
             echo 'deb [signed-by=/usr/share/keyrings/clickhouse-keyring.gpg] https://packages.clickhouse.com/deb stable main' >/etc/apt/sources.list.d/clickhouse.list
             apt-get update -q && apt-get install -yq clickhouse-keeper=26.8.74.6",
        );
    } else {
        machine.sh("curl -fsSL -o /etc/yum.repos.d/clickhouse.repo https://packages.clickhouse.com/rpm/clickhouse.repo
             dnf install -yq clickhouse-keeper-26.8.74.6
             # The same under another name, which the repository file of the bootstrap does not replace.
             sed 's/^\\[clickhouse/[mirror/' /etc/yum.repos.d/clickhouse.repo >/etc/yum.repos.d/mirror.repo");
    }
    let own_id = machine.sh("id -u clickhouse");
    assert_ne!(own_id, "9000");
    machine.sh("systemctl enable --now clickhouse-keeper");
    wait("the Keeper of the image", BOOT, || machine.container.succeeds(KEEPER_SERVES));

    machine.in_background("/root/user-data");
    if distro == "ubuntu" {
        machine.wait_for(&Progress::Done);
        assert_eq!(machine.sh("apt-mark showhold"), "clickhouse-keeper");
        assert!(!machine.sh("apt-get -s upgrade").contains("Inst clickhouse"));
    } else {
        machine.fails_with("enabled repository mirror");
        machine.sh("sed -i 's/^enabled=1/enabled=0/' /etc/yum.repos.d/mirror.repo");
        machine.resume();
        machine.wait_for(&Progress::Done);
        assert_eq!(machine.sh("dnf -q repoquery clickhouse-keeper"), "");
    }
    // It keeps its user, and runs with our settings now.
    assert_eq!(machine.sh("id -u clickhouse; stat -c %U /var/lib/clickhouse-keeper"), format!("{own_id}\nclickhouse"));
    lab.join_keeper();
}

/// The disk of a node that keephouse did not set up moves to a new machine: other user ids, and a
/// ClickHouse from the usual image wrote the data. The new machine is ready before the disk leaves.
pub fn disk_moves_in(distro: &str, version: &str) {
    let old = Container::create(
        &format!("moved-{distro}-old"),
        &["-e", "CLICKHOUSE_SKIP_USER_SETUP=1"],
        &server_image(version),
        &[],
    );
    old.start();
    wait("the old server", BOOT, || old.succeeds("clickhouse-client -q 'SELECT 1'"));
    old.sh("clickhouse-client -q 'CREATE TABLE default.t (x UInt32) ENGINE = MergeTree ORDER BY x'");
    old.sh("clickhouse-client -q 'INSERT INTO default.t SELECT number FROM numbers(100000)'");
    let old_id = old.sh("stat -c %u /var/lib/clickhouse/metadata");
    assert_ne!(old_id, "9000");
    docker_ok(&["stop", "-t", "60", &old.name]);
    let data = tempfile::NamedTempFile::new().unwrap();
    let mut copy = Command::new("docker");
    copy.args(["cp", &format!("{}:/var/lib/clickhouse/.", old.name), "-"]).stdout(data.reopen().unwrap());
    assert!(copy.status().unwrap().success());
    drop(old);

    let template = node("ch1");
    let server = ServerSpec { disk: Disk::Existing { id: "vol-0old".into() }, ..template.server.clone().unwrap() };
    let spec = NodeSpec { version: version.parse().unwrap(), server: Some(server), keeper_id: None, ..template };
    let lab = Lab::new(&format!("moved-{distro}"), distro, &spec);
    let machine = &lab.machine;
    machine.disks(&[]);
    // A fresh Amazon Linux container has no tar.
    let fill = "mkfs.ext4 -q /dev/nvme1n1 && mount /dev/nvme1n1 /mnt && \
                python3 -c 'import sys, tarfile; tarfile.open(fileobj=sys.stdin.buffer, mode=\"r|\").extractall(\"/mnt\", numeric_owner=True)' && \
                umount /mnt";
    let mut write = Command::new("docker");
    write.args(["exec", "-i", &machine.container.name, "bash", "-c", fill]).stdin(data.reopen().unwrap());
    assert!(write.status().unwrap().success());

    machine.in_background("/root/user-data");
    machine.wait_for(&Progress::WaitingForDisk);
    wait("the reason", BOOT, || machine.report().starts_with("waiting: disk vol-0old is not attached"));
    machine.never_started();
    // The installation dies while the look at the disk goes on, and is started again.
    machine.sh("systemctl kill -s KILL keephouse-node-install");
    machine.fails_with("it was killed");
    machine.resume();
    machine.wait_for(&Progress::WaitingForDisk);

    machine.disks(&["nvme1n1 vol0old"]);
    machine.wait_for(&Progress::Done);
    assert_eq!(machine.report(), "ok: mounted /dev/nvme1n1 (vol-0old)");
    // It was one look all the time. A second one would have cut off a check or a format that was under way.
    let looks = "journalctl -u keephouse-data-volume -o cat | grep -c '^Starting keephouse-data-volume'";
    assert_eq!(machine.sh(looks), "1");
    let sql = |query: &str| machine.container.sql(query).unwrap();
    assert_eq!(sql("SELECT version()"), version);
    assert_eq!(sql("SELECT count(), sum(x) FROM default.t"), "100000\t4999950000");
    sql("INSERT INTO default.t VALUES (1)");
    sql("OPTIMIZE TABLE default.t FINAL");
    assert_eq!(machine.sh(&format!("id -u clickhouse; find /var/lib/clickhouse -uid {old_id}")), "9000");

    machine.reboot();
    wait("ClickHouse after the reboot", BOOT, || machine.answers());
    assert_eq!(sql("SELECT count() FROM default.t"), "100001");
}
