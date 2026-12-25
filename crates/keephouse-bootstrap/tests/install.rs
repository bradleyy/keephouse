//! Parts of the installation that protect the machine, one by one.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use common::docker::{Container, machine_image};
use common::{layout, spec};
use keephouse_bootstrap::progress_script;

/// Loads functions from the script that a node runs. What they say when they give up is the output.
const LOAD: &str = "
    set -Eeuo pipefail
    script=/usr/local/lib/keephouse/node-install
    functions() { for name in \"$@\"; do sed -n \"/^$name() {/,/^}/p\" $script; done; }
    source <(sed -n '/^KEY/p; /^REPO=/p' $script; functions add_repository check_cpu)
    source /etc/os-release
    die() { echo \"$*\"; exit 1; }
    update_index() { :; }
";

fn machine(name: &str, distro: &str) -> Container {
    let options = ["--entrypoint", "sleep"];
    let machine = Container::create(&format!("install-{name}"), &options, &machine_image(distro), &["infinity"]);
    machine.start();
    let files = spec(layout()).files().unwrap();
    machine.put(files.iter().find(|file| file.path.ends_with("/node-install")).unwrap());
    machine
}

/// The packages are trusted only because of this key, and on Amazon Linux nothing else is signed.
fn only_the_known_key(distro: &str) {
    let machine = machine(distro, distro);
    let (install, stranger, repository) = if distro == "ubuntu" {
        (
            "apt-get update -q && apt-get install -yq --no-install-recommends curl gpg ca-certificates",
            "/usr/share/keyrings/ubuntu-archive-keyring.gpg",
            "/etc/apt/sources.list.d/clickhouse.sources",
        )
    } else {
        (
            "dnf install -yq gnupg2-minimal",
            "/etc/pki/rpm-gpg/RPM-GPG-KEY-amazon-linux-2023",
            "/etc/yum.repos.d/clickhouse.repo",
        )
    };
    machine.sh(&format!(
        "{install} && mkdir -p /etc/keephouse /keys && cd /keys
         curl -fsSL https://packages.clickhouse.com/rpm/stable/repodata/repomd.xml.key -o right
         gpg --dearmor <right >right.bin
         if grep -q BEGIN {stranger}; then gpg --dearmor <{stranger} >stranger; else cp {stranger} stranger; fi
         cat right.bin stranger >right-first; cat stranger right.bin >right-last; echo hello >no-key"
    ));
    // The download is replaced: its target is the last argument but one.
    let try_key = |key: &str| {
        let result = machine.run(&format!("{LOAD} curl() {{ cp /keys/{key} \"${{@: -2:1}}\"; }}; add_repository"), "");
        (result.status.success(), String::from_utf8(result.stdout).unwrap())
    };
    for key in ["stranger", "right-first", "right-last", "no-key"] {
        let (accepted, why) = try_key(key);
        assert!(!accepted && why.contains("not 3A9EA1193A97B548BE1457D48919F6BD2B48D754"), "{key}: {why}");
        assert!(!machine.succeeds(&format!("ls {repository} /etc/keephouse/clickhouse-repo.asc")), "{key}");
    }
    assert_eq!(try_key("right"), (true, String::new()));
    machine.sh(&format!("grep /etc/keephouse/clickhouse-repo.asc {repository}"));
}

/// ClickHouse says "Illegal instruction" there, and the machine would have to be replaced.
fn old_processors_are_refused(machine: &Container) {
    machine.sh("echo 'flags : fpu avx avx512f' >/old; echo 'flags : fpu avx avx2 bmi2' >/new");
    for (version, cpu, file, fine) in [
        ("26.8.74.6", "x86_64", "/old", false),
        ("26.12.5.12", "x86_64", "/old", false),
        ("26.6.1.1", "x86_64", "/old", false),
        ("26.8.74.6", "x86_64", "/new", true),
        ("26.3.84.3", "x86_64", "/old", true),
        ("26.8.74.6", "aarch64", "/old", true),
    ] {
        let result = machine.run(&format!("{LOAD} KEEPHOUSE_VERSION={version}; check_cpu {cpu} {file}"), "");
        assert_eq!(result.status.success(), fine, "{version} {cpu} {file}: {result:?}");
        assert_eq!(String::from_utf8(result.stdout).unwrap().contains("needs a processor with AVX2"), !fine);
    }
}

/// The cluster was upgraded, or taken back, since the image was made. apt holds the version there.
fn the_image_has_another_version(distro: &str) {
    let machine = machine(&format!("version-{distro}"), distro);
    let (tools, hold) = if distro == "ubuntu" {
        ("apt-get update -q && apt-get install -yq --no-install-recommends curl gpg ca-certificates", "apt-mark hold")
    } else {
        ("dnf install -yq gnupg2-minimal findutils", ":")
    };
    machine.sh(&format!("{tools}; mkdir -p /etc/keephouse /run/keephouse"));
    let names = "clickhouse-common-static clickhouse-server clickhouse-client";
    let install = |version: &str| {
        let script = format!(
            "{LOAD}
             source <(functions last_output when_free add_packages installed_version install_clickhouse
                sed -n '/^OUTPUT=/p; /^apt_options=/p; /^dnf_options=/p' $script)
             log() {{ :; }}; update_index() {{ apt-get update -q >/dev/null; }};
             export DEBIAN_FRONTEND=noninteractive
             packages=({names}); KEEPHOUSE_VERSION={version}
             install_clickhouse 2>/run/keephouse/log || {{ tail /run/keephouse/log; exit 1; }}"
        );
        let result = machine.run(&script, "");
        (result.status.success(), String::from_utf8(result.stdout).unwrap())
    };
    let versions = || {
        let list = if distro == "ubuntu" {
            format!("dpkg-query -W -f '${{db:Status-Status}} ${{Version}}\\n' {names} | sort -u")
        } else {
            format!("rpm -q --qf 'installed %{{VERSION}}\\n' {names} | sort -u")
        };
        machine.sh(&list)
    };
    assert_eq!(install("26.3.84.3"), (true, String::new()));
    assert_eq!(versions(), "installed 26.3.84.3");
    machine.sh(&format!("{hold} {names}"));
    for version in ["26.8.74.6", "26.3.84.3"] {
        let (done, said) = install(version);
        assert!(done, "{version}: {said}");
        assert_eq!(versions(), format!("installed {version}"));
        assert!(install(version).0, "there is nothing left to do");
    }

    // What another version has written is not touched.
    for file in ["/var/lib/clickhouse/status", "/var/lib/clickhouse-keeper/snapshots"] {
        machine.sh(&format!("mkdir -p $(dirname {file}) && echo x >{file}"));
        let (done, said) = install("26.8.74.6");
        assert!(!done && said.contains("this image has data of another version than 26.8.74.6"), "{said}");
        assert_eq!(versions(), "installed 26.3.84.3");
        assert!(install("26.3.84.3").0, "the right version is no reason to look");
        machine.sh(&format!("rm {file}"));
    }
}

/// A new Ubuntu machine often updates itself while keephouse installs.
fn other_package_work_is_waited_for(machine: &Container) {
    let hold = |packages: &str| {
        let result = machine.run(
            &format!(
                "{LOAD}
                 source <(functions last_output when_free keep_version; sed -n '/^OUTPUT=/p' $script)
                 mkdir -p /run/keephouse; log() {{ :; }}; sleep() {{ command sleep 1; }}
                 packages=({packages}); keep_version"
            ),
            "",
        );
        (result.status.success(), String::from_utf8(result.stdout).unwrap())
    };
    for lock in ["lock-frontend", "lock"] {
        let python = format!(
            "import fcntl, time; file = open(\"/var/lib/dpkg/{lock}\", \"w\"); fcntl.lockf(file, fcntl.LOCK_EX); time.sleep(4)"
        );
        machine.sh(&format!("apt-mark unhold coreutils; python3 -c '{python}' >/dev/null 2>&1 & sleep 1"));
        assert_eq!(hold("coreutils"), (true, String::new()));
        assert_eq!(machine.sh("apt-mark showhold"), "coreutils");
    }
    // Waiting does not help here, and the reason is told.
    let (held, why) = hold("no-such-package");
    assert!(!held && why.contains("Unable to locate package no-such-package"), "{why}");
}

/// The question comes at the moment when the installation ends: it is not taken for a crash.
fn the_end_during_a_look(machine: &Container) {
    machine.sh("mkdir -p /fake /run/keephouse /var/lib/keephouse /var/lib/cloud/data; echo i-1 >/var/lib/cloud/data/instance-id; touch /run/keephouse/node-install.lock");
    let ends_with = |last_act: &str| {
        machine.sh("rm -f /var/lib/keephouse/bootstrapped; echo running >/run/keephouse/bootstrap");
        let flock = format!("#!/bin/sh\n{last_act}\n");
        assert!(machine.run("cat >/fake/flock && chmod +x /fake/flock", &flock).status.success());
        machine.sh(&format!("PATH=/fake:$PATH\n{}", progress_script().body))
    };
    let done = "cp /var/lib/cloud/data/instance-id /var/lib/keephouse/bootstrapped; rm -f /run/keephouse/bootstrap";
    assert_eq!(ends_with(done), "done");
    assert_eq!(ends_with("echo failed: no disk >/run/keephouse/bootstrap"), "failed: no disk");
    assert_eq!(ends_with("exit 1"), "running");
    assert_eq!(ends_with(""), "failed: it was killed, or crashed, before it could say why");
}

#[test]
#[ignore = "needs Docker"]
fn busy_package_manager() {
    other_package_work_is_waited_for(&machine("busy", "ubuntu"));
}

#[test]
#[ignore = "needs Docker"]
fn progress() {
    the_end_during_a_look(&machine("progress", "ubuntu"));
}

#[test]
#[ignore = "needs Docker"]
fn the_signing_key_on_ubuntu() {
    only_the_known_key("ubuntu");
}

#[test]
#[ignore = "needs Docker"]
fn the_signing_key_on_amazon_linux() {
    only_the_known_key("al2023");
}

#[test]
#[ignore = "needs Docker"]
fn an_image_with_another_version_on_ubuntu() {
    the_image_has_another_version("ubuntu");
}

#[test]
#[ignore = "needs Docker"]
fn an_image_with_another_version_on_amazon_linux() {
    the_image_has_another_version("al2023");
}

#[test]
#[ignore = "needs Docker"]
fn processors() {
    old_processors_are_refused(&machine("processors", "ubuntu"));
}
