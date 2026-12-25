//! When the data disk is formatted, mounted or refused.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::sync::Mutex;

use common::docker::{Container, machine_image, turn};
use common::{layout, spec};

/// The cases are in `docker/disk-cases.sh`. They run the script a node gets, on both systems, because
/// the versions of `blkid`, `mkfs` and `mdadm` differ.
fn disk_cases(distro: &str) {
    // RAID arrays belong to the whole kernel, and both runs use the same name.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let _turn = turn(&ONE_AT_A_TIME);

    let image = machine_image(distro);
    // The host's /dev, because a container's own does not show loop devices made later.
    let options = ["--privileged", "-v", "/dev:/dev", "--entrypoint", "sleep"];
    let mut machine = Container::create(&format!("disk-{distro}"), &options, &image, &["infinity"]);
    machine.cleanup = Some(
        "umount /var/lib/clickhouse; array=$(readlink -f /dev/md/keephouse); mdadm --stop /dev/md/keephouse
         rm -f \"$array\" /dev/md/keephouse
         for disk in /disks/nvme?n1; do [[ ! -L $disk ]] || losetup -d \"$(readlink \"$disk\")\"; done",
    );
    machine.start();
    let files = spec(layout()).files().unwrap();
    machine.put(files.iter().find(|file| file.path.ends_with("/data-volume")).unwrap());
    machine.sh("groupadd --gid 9000 clickhouse && useradd --uid 9000 --gid 9000 clickhouse");
    let result = machine.run("/test/disk-cases.sh", "");
    let output = String::from_utf8_lossy(&result.stdout);
    assert!(result.status.success(), "{output}\n{}", String::from_utf8_lossy(&result.stderr));
}

#[test]
#[ignore = "needs Docker"]
fn on_ubuntu() {
    disk_cases("ubuntu");
}

#[test]
#[ignore = "needs Docker"]
fn on_amazon_linux() {
    disk_cases("al2023");
}
