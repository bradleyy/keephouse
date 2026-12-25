//! Every shell script, read by shellcheck.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use common::docker::{PREFIX, docker};
use common::{layout, spec};

/// Optional checks are on too, except for these:
/// - SC2154: the variables come from node.env and os-release;
/// - SC2250: `$a` instead of `${a}`;
/// - SC2249: a `case` without a default;
/// - SC2310, SC2311, SC2312: every place where a failure is ignored. They were read one by one, and the
///   tests in `disk.rs` cover the ones that matter.
const LEFT_OUT: &str = "SC2154,SC2249,SC2250,SC2310,SC2311,SC2312";

fn complaints(name: &str, script: &str) -> String {
    let name = format!("{PREFIX}shellcheck-{name}");
    let run = ["run", "--rm", "-i", "--memory=500m", "--cpus=2", "--name", &name, "koalaman/shellcheck:stable"];
    let output = docker(&[&run[..], &["-s", "bash", "-o", "all", "-e", LEFT_OUT, "-"]].concat(), script);
    // Neither a missing image nor a crash may look like a clean script.
    assert!(matches!(output.status, 0 | 1), "shellcheck did not run: {output:?}");
    assert_eq!(output.success(), output.stdout.is_empty());
    output.stdout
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
