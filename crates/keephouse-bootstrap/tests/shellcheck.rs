//! Every shell script, read by shellcheck.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::io::Write as _;
use std::process::{Command, Stdio};

use common::docker::PREFIX;
use common::{layout, spec};

/// Optional checks are on too, except for these:
/// - SC2154: the variables come from node.env and os-release;
/// - SC2250: `$a` instead of `${a}`;
/// - SC2249: a `case` without a default;
/// - SC2310, SC2311, SC2312: every place where a failure is ignored. They were read one by one, and the
///   tests in `disk.rs` cover the ones that matter.
const LEFT_OUT: &str = "SC2154,SC2249,SC2250,SC2310,SC2311,SC2312";

fn complaints(name: &str, script: &str) -> String {
    let mut child = Command::new("docker")
        .args(["run", "--rm", "-i", "--memory=500m", "--cpus=2", "--name", &format!("{PREFIX}shellcheck-{name}")])
        .args(["koalaman/shellcheck:stable", "-s", "bash", "-o", "all", "-e", LEFT_OUT, "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    // Neither a missing image nor a crash may look like a clean script.
    assert!(matches!(output.status.code(), Some(0 | 1)), "shellcheck did not run: {:?}", output.status);
    assert_eq!(output.status.success(), text.is_empty());
    text
}

#[test]
#[ignore = "needs Docker"]
fn scripts_are_clean() {
    let user_data = spec(layout()).user_data().unwrap();
    for (name, script) in [
        ("data-volume", include_str!("../files/lib/data-volume")),
        ("node-install", include_str!("../files/lib/node-install")),
        ("secrets", include_str!("../files/lib/secrets")),
        ("user-data", &user_data),
    ] {
        assert_eq!(complaints(name, script), "", "{name}");
    }
    assert!(complaints("broken", "#!/bin/bash\nrm -rf $1/x\n").contains("SC2086"), "the check itself does not work");
}
