//! A blank machine of each system becomes a running node from its user data alone, and survives reboots.
//!
//! The machines are containers with a real systemd, real packages from packages.clickhouse.com and a
//! real loop device as disk. What AWS provides is faked: the metadata service, SSM, and the model and
//! serial number of the disk.

#![allow(clippy::unwrap_used, reason = "tests")]

#[path = "../common/mod.rs"]
mod common;
mod machine;
mod trouble;

use std::sync::Mutex;

use common::docker::{turn, wait};
use common::{member, server, spec};
use keephouse_bootstrap::{Layout, NodeSpec, Progress};
use machine::{BOOT, KEEPER_SERVES, Lab, Machine, SERVER_RUNS};

pub fn node(host: &str) -> NodeSpec {
    let keepers = [member(1, "k1"), member(2, host)];
    let layout = Layout::new("main", &[server("ch1", "1")], &keepers).unwrap();
    NodeSpec { host: host.into(), keeper_id: Some(2), ..spec(layout) }
}

fn keeper_only(distro: &str) {
    let lab = Lab::new(&format!("keeper-{distro}"), distro, &NodeSpec { server: None, ..node("k2") });
    let machine = &lab.machine;
    // First with a setting that Keeper cannot read. systemd starts it, and it ends at once.
    let broken = "/etc/clickhouse-keeper/keeper_config.d/zzz.xml";
    machine.sh(&format!(
        "mkdir -p /etc/clickhouse-keeper/keeper_config.d && echo '<clickhouse><keeper_server><server_id>x</server_id></keeper_server></clickhouse>' >{broken}"
    ));
    machine.in_background("/root/user-data");
    machine.fails_with("clickhouse-keeper does not stay up");
    machine.sh(&format!("rm {broken}"));
    machine.resume();
    machine.wait_for(&Progress::Done);
    machine.runs("clickhouse-keeper");
    assert!(!machine.container.succeeds("ls /etc/clickhouse-server /usr/local/lib/keephouse/data-volume"));
    lab.join_keeper();

    machine.reboot();
    wait("Keeper after the reboot", BOOT, || machine.container.succeeds(KEEPER_SERVES));
    assert_eq!(machine.progress(), Progress::Done);
    if distro == "ubuntu" {
        assert_eq!(machine.sh("apt-mark showhold"), "clickhouse-keeper");
    }
}

fn boot(distro: &str) {
    let lab = Lab::new(&format!("boot-{distro}"), distro, &node("ch1"));
    let machine = &lab.machine;
    let sh = |script: &str| machine.sh(script);

    // The first try fails: the connection to SSM breaks right after the secrets were sent.
    sh("touch /test/cut");
    machine.in_background("/root/user-data");
    machine.fails_with("secrets could not be read");
    machine.never_started();
    if distro == "ubuntu" {
        no_start_without_secrets(machine);
        sh("rm /test/cut");
        machine.resume();
    } else {
        // Nobody has to ask for a second try after a reboot.
        sh("rm /test/cut");
        machine.reboot();
        machine.wait_for(&Progress::WaitingForDisk);
        // The new disk is there, and stays blank until kh names it.
        wait("the reason", BOOT, || machine.report().starts_with("waiting: kh has not said yet"));
        sh("sleep 5; ! blkid -p /dev/nvme1n1");
        // While one installation runs, a second one does nothing.
        let second = machine.container.run("timeout 30 /usr/local/lib/keephouse/node-install", "");
        assert!(!second.status.success() && String::from_utf8_lossy(&second.stderr).contains("already running"));
        machine.resume();
        assert_eq!(machine.progress(), Progress::WaitingForDisk);
        machine.permit();
    }
    machine.wait_for(&Progress::Done);
    assert_eq!(machine.report(), "ok: mounted /dev/nvme1n1 (vol-0new)");
    the_node(machine);
    lab.join_keeper();
    no_secrets_in_logs(machine);

    // Data that must survive.
    let sql = |query: &str| {
        machine.container.sql(query).unwrap_or_else(|error| panic!("{query}: {error}\n{}", machine.log()))
    };
    sql("CREATE TABLE default.t ON CLUSTER main (x UInt32) ENGINE = ReplicatedMergeTree ORDER BY x");
    sql("INSERT INTO default.t SELECT number FROM numbers(100000)");
    let sum = "SELECT count(), sum(x) FROM default.t";
    let expected = "100000\t4999950000";
    let uuid = sh("blkid -s UUID -o value /dev/nvme1n1");

    // Old user data and a second installation change nothing, and do not touch the server.
    let running = "systemctl show -p MainPID clickhouse-server clickhouse-keeper | sort";
    let files = "find /etc/clickhouse-* /etc/keephouse /etc/systemd/system -type f -exec sha256sum {} + | sort";
    let before = (sh(running), sh(files));
    sh("/root/user-data");
    machine.resume();
    assert_eq!((sh(running), sh(files)), before);

    // Reboot, and reboot with the disks in another order and a blank one in between.
    machine.reboot();
    wait("ClickHouse after the reboot", BOOT, || machine.answers());
    assert_eq!(sql(sum), expected);
    assert_eq!(machine.progress(), Progress::Done);
    machine.sh("systemctl stop clickhouse-server && umount /var/lib/clickhouse && truncate -s 20G /images/nvme1n1.blank && losetup -d \"$(readlink /dev/nvme1n1)\" && mv /images/nvme1n1 /images/nvme2n1 && mv /images/nvme1n1.blank /images/nvme1n1");
    machine.disks(&["nvme1n1 vol0blank", "nvme2n1 vol0new"]);
    machine.reboot();
    wait("ClickHouse after the disks changed places", BOOT, || machine.answers());
    assert_eq!(sql(sum), expected);
    assert_eq!(machine.report(), "ok: mounted /dev/nvme2n1 (vol-0new)");
    assert!(!machine.container.succeeds("blkid -p /dev/nvme1n1"), "the blank disk was touched");

    without_its_disk(machine);

    // The disk is back.
    machine.disks(&["nvme1n1 vol0blank", "nvme2n1 vol0new"]);
    sh("systemctl start keephouse-data-volume clickhouse-server");
    wait("ClickHouse with its disk", BOOT, || machine.answers());
    assert_eq!(sql(sum), expected);
    assert_eq!(sh("blkid -s UUID -o value /dev/nvme2n1"), uuid);

    updates_leave_clickhouse_alone(machine, distro);
    an_image_of_it_does_not_start(machine);
}

/// The packages make the server start at every boot. A reboot before the cluster's secrets are there must
/// not bring it up, although its disk is ready.
fn no_start_without_secrets(machine: &Machine) {
    machine.permit();
    machine.reboot();
    wait("the disk", BOOT, || machine.report().starts_with("ok: mounted"));
    machine.fails_with("secrets could not be read");
    wait("the server to be tried", BOOT, || {
        assert!(!machine.container.succeeds("exec 3<>/dev/tcp/127.0.0.1/8123"), "it started without the secrets");
        machine.container.succeeds("journalctl -b -u clickhouse-server -o cat | grep -q 'Control process exited'")
    });
    assert_eq!(machine.sh("systemctl is-enabled clickhouse-server"), "enabled", "the package has changed");
}

/// What every node must be, whichever system it runs.
fn the_node(machine: &Machine) {
    let sh = |script: &str| machine.sh(script);
    let sql = |query: &str| machine.container.sql(query).unwrap();
    assert_eq!(sql("SELECT version(), getMacro('replica')"), "26.8.74.6\tch1");
    assert_eq!(sh("id -u clickhouse; id -g clickhouse"), "9000\n9000");
    assert_eq!(
        sh("stat -c '%U:%G %a' /var/lib/clickhouse /etc/keephouse/client.xml /etc/keephouse/node.env"),
        "clickhouse:clickhouse 700\nroot:root 600\nroot:root 600"
    );
    assert!(machine.container.succeeds(SERVER_RUNS));
    assert!(machine.container.succeeds("command -v openssl"), "kh could not run a statement with a secret here");
    // A secret with characters that XML knows arrives unchanged.
    let secrets = sh("cat /etc/clickhouse-server/config.d/zz-keephouse-secrets.xml");
    assert!(secrets.replace("&apos;", "&#39;").contains("<password>inter&lt;&amp;&quot;&#39;secret<"), "{secrets}");
    for unit in ["clickhouse-server", "clickhouse-keeper", "keephouse-data-volume"] {
        machine.runs(unit);
    }
}

fn no_secrets_in_logs(machine: &Machine) {
    let password = machine.sh("sed -n 's/.*<password>\\(.*\\)<.password>.*/\\1/p' /etc/keephouse/client.xml");
    let search = "journalctl --no-pager >/tmp/journal && grep -lF -f - /tmp/journal /var/log/cloud-init-output.log \
                  /var/log/clickhouse-*/* /var/lib/clickhouse/preprocessed_configs/config.xml";
    let secrets =
        ["inter<", "inter&lt;", "cluster<", "cluster&lt;", "mock/secret+key", "mock-session-token", &password];
    let found = machine.container.run(search, &secrets.join("\n"));
    assert_eq!(
        (found.status.code(), String::from_utf8_lossy(&found.stdout).as_ref()),
        (Some(1), ""),
        "secrets in a log"
    );
}

/// The disk is gone, or a blank one took its place: nothing starts, nothing is formatted.
fn without_its_disk(machine: &Machine) {
    let sh = |script: &str| machine.sh(script);
    sh(
        "systemctl stop clickhouse-server && umount /var/lib/clickhouse && echo KEEPHOUSE_DISK_WAIT=5 >>/etc/keephouse/node.env",
    );
    machine.disks(&["nvme1n1 vol0blank"]);
    machine.reboot();
    wait("the refusal", BOOT, || machine.report().starts_with("refused (10): disk vol-0new is not attached"));
    assert!(!machine.container.succeeds("systemctl start clickhouse-server"));
    machine.never_started();
    assert!(!machine.container.succeeds("blkid -p /dev/nvme1n1"), "the blank disk was formatted");

    // A disk that says it is ours but is blank.
    machine.disks(&["nvme1n1 vol0new"]);
    assert!(!machine.container.succeeds("systemctl start clickhouse-server"));
    assert!(machine.report().starts_with("refused (13)"), "{}", machine.report());
    machine.never_started();

    // systemd believes the disk is mounted, but somebody has unmounted it.
    machine.disks(&["nvme1n1 vol0blank", "nvme2n1 vol0new"]);
    sh("systemctl start clickhouse-server");
    wait("ClickHouse", BOOT, || machine.answers());
    machine.container.run("systemctl kill -s KILL clickhouse-server", "");
    // On a busy machine it takes seconds until the killed process lets go of the disk.
    wait("the disk to be free", BOOT, || machine.container.succeeds("umount /var/lib/clickhouse"));
    // systemd starts it again after 30 seconds, and that must fail.
    wait("the automatic restart", BOOT, || {
        assert!(!machine.answers(), "ClickHouse started without its disk");
        machine
            .container
            .succeeds("journalctl -u clickhouse-server -n 20 --no-pager -o cat | grep -qE 'Control process exited|[Aa]ssert.* failed'")
    });
    machine.never_started();
    // And by hand, past systemd.
    machine.container.run("timeout 20 clickhouse start", "");
    assert!(!machine.answers());
    machine.never_started();
    sh("systemctl stop clickhouse-server keephouse-data-volume");
}

fn updates_leave_clickhouse_alone(machine: &Machine, distro: &str) {
    let sh = |script: &str| machine.sh(script);
    if distro == "ubuntu" {
        assert_eq!(sh("apt-mark showhold | sort"), "clickhouse-client\nclickhouse-common-static\nclickhouse-server");
        let pids = "systemctl show -p MainPID clickhouse-server clickhouse-keeper | sort";
        let before = sh(pids);
        // A new file for a library that every service has loaded, as after a security update.
        let restarted = sh("DEBIAN_FRONTEND=noninteractive apt-get -y install --reinstall libc6 2>&1");
        assert!(restarted.contains("systemctl restart"), "needrestart did nothing: {restarted}");
        assert_eq!(sh(pids), before);
    } else {
        assert_eq!(sh("dnf -q --cacheonly repolist --enabled | grep -c clickhouse || true"), "0");
    }
}

/// Machines are sometimes made from an image of a running one.
fn an_image_of_it_does_not_start(machine: &Machine) {
    let sh = |script: &str| machine.sh(script);
    sh(
        "systemctl stop clickhouse-server clickhouse-keeper keephouse-data-volume && umount /var/lib/clickhouse; echo i-0fff >/var/lib/cloud/data/instance-id",
    );
    assert!(
        !machine.container.succeeds("systemctl start clickhouse-keeper"),
        "Keeper started as a copy of another member"
    );
    assert!(!machine.container.succeeds("systemctl start clickhouse-server"));
    assert!(machine.report().starts_with("refused (11)"), "{}", machine.report());
    machine.never_started();
    assert!(!machine.container.succeeds("/root/user-data"));
    machine.resume();
    let Progress::Failed(why) = machine.progress() else { panic!("{:?}", machine.progress()) };
    assert!(why.starts_with("this image was made from the node on i-0123456789abcdef0;"), "{why}");
}

/// One machine for each system at a time: together with their Keepers, that is four containers.
fn on(distro: &str, test: fn(&str)) {
    static UBUNTU: Mutex<()> = Mutex::new(());
    static AMAZON: Mutex<()> = Mutex::new(());
    let _turn = turn(if distro == "ubuntu" { &UBUNTU } else { &AMAZON });
    test(distro);
}

#[test]
#[ignore = "needs Docker"]
fn server_and_keeper_on_ubuntu() {
    on("ubuntu", boot);
}

#[test]
#[ignore = "needs Docker"]
fn server_and_keeper_on_amazon_linux() {
    on("al2023", boot);
}

#[test]
#[ignore = "needs Docker"]
fn keeper_only_on_ubuntu() {
    on("ubuntu", keeper_only);
}

#[test]
#[ignore = "needs Docker"]
fn killed_on_ubuntu() {
    on("ubuntu", trouble::killed);
}

#[test]
#[ignore = "needs Docker"]
fn killed_on_amazon_linux() {
    on("al2023", trouble::killed);
}

#[test]
#[ignore = "needs Docker"]
fn an_image_with_clickhouse_on_ubuntu() {
    on("ubuntu", trouble::installed_already);
}

#[test]
#[ignore = "needs Docker"]
fn an_image_with_clickhouse_on_amazon_linux() {
    on("al2023", trouble::installed_already);
}

/// The oldest and the newest supported line, which the other tests do not install from packages.
#[test]
#[ignore = "needs Docker"]
fn a_disk_moves_to_ubuntu() {
    on("ubuntu", |distro| trouble::disk_moves_in(distro, "26.12.5.12"));
}

#[test]
#[ignore = "needs Docker"]
fn a_disk_moves_to_amazon_linux() {
    on("al2023", |distro| trouble::disk_moves_in(distro, "26.3.84.3"));
}

#[test]
#[ignore = "needs Docker"]
fn keeper_only_on_amazon_linux() {
    on("al2023", keeper_only);
}
