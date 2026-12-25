//! Promises of [`NodeExec`]. The node needs bash, coreutils and a user `daemon`.

use std::time::Duration;

use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::{Error, Node};
use sha2::{Digest, Sha256};

use super::{fails_soon, nobody};

/// Run the suite on a node that is up. It writes only below a new folder in `/tmp`, and removes it.
pub async fn all(exec: &dyn NodeExec, node: &Node) {
    a_failing_script_is_an_output(exec, node).await;
    every_exit_status_is_reported(exec, node).await;
    scripts_run_as_root(exec, node).await;
    scripts_run_with_bash_and_without_a_terminal(exec, node).await;
    a_script_arrives_unchanged(exec, node).await;
    a_long_output_is_whole_or_marked(exec, node).await;
    an_unknown_node_is_an_error(exec, node).await;

    let dir = format!("/tmp/keephouse-contract-{}", uuid::Uuid::new_v4());
    sh(exec, node, &format!("mkdir -p {dir}")).await;
    a_script_runs_once(exec, node, &dir).await;
    a_slow_script_times_out(exec, node, &dir).await;
    a_file_arrives_unchanged(exec, node, &dir).await;
    a_file_has_its_mode_and_owner(exec, node, &dir).await;
    a_file_is_replaced_as_a_whole(exec, node, &dir).await;
    a_path_may_have_spaces_and_quotes(exec, node, &dir).await;
    missing_parent_folders_are_created(exec, node, &dir).await;
    sh(exec, node, &format!("rm -rf {dir}")).await;
}

async fn run(exec: &dyn NodeExec, node: &Node, body: &str) -> Output {
    let result = exec.run(node, &Script::new("keephouse contract", body)).await;
    result.unwrap_or_else(|e| panic!("{e}, for script:\n{body}"))
}

/// Run a script that must succeed, and return what it printed.
async fn sh(exec: &dyn NodeExec, node: &Node, body: &str) -> String {
    let output = run(exec, node, body).await;
    assert!(output.success() && !output.truncated, "{output:?}, for script:\n{body}");
    output.stdout
}

async fn put(exec: &dyn NodeExec, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) {
    exec.put_file(node, path, contents, mode, owner).await.unwrap_or_else(|e| panic!("put_file {path}: {e}"));
}

pub async fn a_failing_script_is_an_output(exec: &dyn NodeExec, node: &Node) {
    let output = run(exec, node, "echo to-out\necho to-err >&2\nexit 3").await;
    assert_eq!(output.status, 3, "{output:?}");
    assert_eq!(output.stdout.trim_end(), "to-out");
    assert!(output.stderr.contains("to-err"), "{output:?}");
}

/// Providers give some statuses a meaning of their own: SSM reboots the machine after 194.
pub async fn every_exit_status_is_reported(exec: &dyn NodeExec, node: &Node) {
    for status in [0, 1, 124, 127, 194, 255] {
        assert_eq!(run(exec, node, &format!("exit {status}")).await.status, status);
    }
}

pub async fn scripts_run_as_root(exec: &dyn NodeExec, node: &Node) {
    assert_eq!(sh(exec, node, "id -u").await.trim_end(), "0");
}

/// With a terminal, `clickhouse-client` would ask there for a password and never end.
pub async fn scripts_run_with_bash_and_without_a_terminal(exec: &dyn NodeExec, node: &Node) {
    // `sh` has no `[[`.
    sh(exec, node, "[[ bash == bash ]]").await;
    let terminal = run(exec, node, "dd if=/dev/tty count=0").await;
    assert!(!terminal.success(), "scripts have a terminal: {terminal:?}");
}

pub async fn a_script_arrives_unchanged(exec: &dyn NodeExec, node: &Node) {
    // SSM fills in `{{ }}` by itself unless it is told not to.
    let nasty = r#"$HOME "two  spaces" `id` \n \\ ; & | > %s é {{ global:DATE }} {{ssm:/x}}"#;
    // A comment line and an empty line, in case the lines get joined.
    let body = format!("# first line\n\nprintf '%s\\n' '{nasty}'\necho done");
    assert_eq!(sh(exec, node, &body).await.trim_end(), format!("{nasty}\ndone"));
}

pub async fn a_long_output_is_whole_or_marked(exec: &dyn NodeExec, node: &Node) {
    let whole = |text: &str| text.trim_end().ends_with("\n40000") && text.lines().count() == 40_000;
    let output = run(exec, node, "seq 1 40000").await;
    let bytes = output.stdout.len();
    assert!(whole(&output.stdout) || output.truncated, "stdout was cut at {bytes} bytes and not marked");
    let output = run(exec, node, "seq 1 40000 >&2").await;
    let bytes = output.stderr.len();
    assert!(whole(&output.stderr) || output.truncated, "stderr was cut at {bytes} bytes and not marked");
}

/// `dir` is an empty folder on the node, here and below.
pub async fn a_script_runs_once(exec: &dyn NodeExec, node: &Node, dir: &str) {
    sh(exec, node, &format!("echo ran >> {dir}/count")).await;
    assert_eq!(sh(exec, node, &format!("cat {dir}/count")).await, "ran\n", "one call ran the script more than once");
    sh(exec, node, &format!("rm -f {dir}/count")).await;
}

/// The script must have been sent: a caller that gets a timeout has to assume that it ran. So the error must not be
/// [`Error::NotSent`], after which callers simply send it again.
pub async fn a_slow_script_times_out(exec: &dyn NodeExec, node: &Node, dir: &str) {
    let script = Script::new("keephouse contract: slow", format!("echo began >> {dir}/slow\nsleep 50"));
    let script = script.with_timeout(Duration::from_secs(10));
    let error = fails_soon("a script slower than its timeout", exec.run(node, &script)).await;
    assert!(!matches!(error, Error::NotSent { .. }), "the script ran, and the error says: {error}");
    assert_eq!(sh(exec, node, &format!("cat {dir}/slow")).await, "began\n", "the slow script never ran");
    sh(exec, node, &format!("rm -f {dir}/slow")).await;
}

pub async fn an_unknown_node_is_an_error(exec: &dyn NodeExec, node: &Node) {
    let nobody = nobody(node);
    let script = Script::new("keephouse contract", "true").with_timeout(Duration::from_secs(5));
    fails_soon("a script on an unknown node", exec.run(&nobody, &script)).await;
    let put = exec.put_file(&nobody, "/tmp/keephouse-contract", b"x", 0o600, "root:root");
    fails_soon("put_file on an unknown node", put).await;
}

pub async fn a_file_arrives_unchanged(exec: &dyn NodeExec, node: &Node, dir: &str) {
    let every_byte: Vec<u8> = (0..=255).collect();
    let shell_text = b"it's $HOME `id` \\ \"x\"\nEOF\nno newline at the end";
    // Larger than what fits into one SSM command.
    let large: Vec<u8> = (0_u32..50_000).flat_map(u32::to_le_bytes).collect();
    let path = format!("{dir}/contents");
    let mut there: &[u8] = b"";
    for contents in [b"", &every_byte[..], shell_text, &large] {
        match exec.put_file(node, &path, contents, 0o600, "root:root").await {
            Ok(()) => there = contents,
            // Too large may be an error, but then the old file must still be there.
            Err(_) if contents.len() > 60_000 => {}
            Err(error) => panic!("put_file of {} bytes: {error}", contents.len()),
        }
        let sum = sh(exec, node, &format!("sha256sum {path}")).await;
        let expected = hex::encode(Sha256::digest(there));
        assert_eq!(sum.split(' ').next(), Some(&*expected), "after put_file of {} bytes", contents.len());
    }
    sh(exec, node, &format!("rm -f {path}")).await;
}

pub async fn a_file_has_its_mode_and_owner(exec: &dyn NodeExec, node: &Node, dir: &str) {
    let path = format!("{dir}/mode");
    // The second and third time the file is already there with another mode or owner.
    for (mode, owner) in [(0o600, "daemon:daemon"), (0o644, "daemon:daemon"), (0o755, "root:root")] {
        put(exec, node, &path, b"x", mode, owner).await;
        let seen = sh(exec, node, &format!("stat -c '%a %U:%G' {path}")).await;
        assert_eq!(seen.trim_end(), format!("{mode:o} {owner}"));
    }
    sh(exec, node, &format!("rm -f {path}")).await;
}

/// A reader sees the old file or the new one, never a half-written one.
pub async fn a_file_is_replaced_as_a_whole(exec: &dyn NodeExec, node: &Node, dir: &str) {
    let path = format!("{dir}/config.xml");
    put(exec, node, &path, b"old", 0o644, "root:root").await;
    // A second name for the old file. Writing into the file in place would change it as well.
    sh(exec, node, &format!("ln {path} {dir}/held-open")).await;
    put(exec, node, &path, b"new", 0o644, "root:root").await;
    assert_eq!(sh(exec, node, &format!("cat {path}")).await, "new");
    assert_eq!(sh(exec, node, &format!("cat {dir}/held-open")).await, "old", "the file was written in place");
    let left = sh(exec, node, &format!("ls -A {dir}")).await;
    assert_eq!(left.lines().collect::<Vec<_>>(), ["config.xml", "held-open"], "put_file left something behind");
    sh(exec, node, &format!("rm -f {path}\nrm -f {dir}/held-open")).await;
}

pub async fn a_path_may_have_spaces_and_quotes(exec: &dyn NodeExec, node: &Node, dir: &str) {
    put(exec, node, &format!("{dir}/it's  $HOME"), b"found", 0o600, "root:root").await;
    let listed = sh(exec, node, &format!("ls -A {dir}")).await;
    assert_eq!(listed.trim_end(), "it's  $HOME");
    assert_eq!(sh(exec, node, &format!(r"cat '{dir}/it'\''s  $HOME'")).await, "found");
}

pub async fn missing_parent_folders_are_created(exec: &dyn NodeExec, node: &Node, dir: &str) {
    put(exec, node, &format!("{dir}/new/deeper/file"), b"found", 0o600, "root:root").await;
    assert_eq!(sh(exec, node, &format!("cat {dir}/new/deeper/file")).await, "found");
}
