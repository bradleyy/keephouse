//! `kh` as a process: arguments, config files, exit codes, pipes, signals and a real terminal.

#![allow(clippy::unwrap_used)]

use std::fs;
use std::io::{PipeReader, PipeWriter, Read, Write, pipe};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant, SystemTime};

use predicates::prelude::*;
use predicates::str::contains;
use tempfile::TempDir;

/// Turns a hang into a failure. Long, because a busy computer can take many seconds just to start a process.
const PATIENCE: Duration = Duration::from_secs(120);

const CONFIG: &str = "\
[clusters.prod]
provider = \"aws\"
clickhouse_cluster = \"main\"
new_nodes = { interserver_password = \"/a\", cluster_secret = \"/b\" }
";

/// `kh` in an empty folder, with no config from the person who runs the tests. It finds no `docker` and no AWS account
/// either: the cluster that `kh local down` destroys could be theirs.
fn kh(folder: &TempDir) -> assert_cmd::Command {
    let mut command = assert_cmd::Command::new(assert_cmd::cargo::cargo_bin!("kh"));
    command.current_dir(folder).env("PATH", folder.path()).timeout(PATIENCE);
    alone(&mut command, folder);
    command
}

/// Take away what the person who runs the tests has set up.
fn alone(command: &mut assert_cmd::Command, folder: &TempDir) {
    command.env("HOME", folder.path()).env_remove("XDG_CONFIG_HOME").env_remove("KH_CONFIG");
    for (name, _) in std::env::vars_os().filter(|(name, _)| name.to_string_lossy().starts_with("AWS_")) {
        command.env_remove(name);
    }
    // A machine on EC2 would answer with its own region and role.
    command.env("AWS_EC2_METADATA_DISABLED", "true");
}

/// How `kh status` ends here. It comes after the config was found and read.
const NO_REGION: &str = "no AWS region is set";

const NO_DOCKER: &str = "cannot run the `docker` command";

fn empty() -> TempDir {
    tempfile::tempdir().unwrap()
}

fn configured() -> TempDir {
    let folder = empty();
    fs::write(folder.path().join("kh.toml"), CONFIG).unwrap();
    folder
}

fn args(line: &str) -> Vec<&str> {
    line.split_whitespace().collect()
}

const COMMANDS: [&str; 31] = [
    "",
    "status",
    "doctor",
    "node",
    "node replace",
    "node add",
    "node remove",
    "restart",
    "upgrade",
    "abandon",
    "backup",
    "backup create",
    "backup list",
    "backup verify",
    "backup restore",
    "backup prune",
    "migrate",
    "migrate new",
    "migrate make",
    "migrate plan",
    "migrate apply",
    "migrate down",
    "migrate status",
    "migrate check",
    "migrate repair",
    "migrate settle",
    "local",
    "local up",
    "local down",
    "local status",
    "completions",
];

fn help(command: &str) -> String {
    let output = kh(&empty()).args(args(command)).arg("--help").assert().code(0).stderr("").get_output().clone();
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn help_reads_well() {
    let mut all = String::new();
    for command in COMMANDS {
        let text = help(command);
        assert!(text.lines().all(|l| l.chars().count() <= 100), "{text}");
        // The global options are the same everywhere, so show them once.
        let own = if command.is_empty() {
            text
        } else {
            let (before, rest) = text.split_once("Global options:\n").unwrap();
            let after = rest.split_once("\n\n").unwrap().1;
            format!("{before}{after}")
        };
        all += &format!("$ kh {command} --help\n{own}\n");
    }
    insta::assert_snapshot!(all);
}

#[test]
fn every_command_has_an_example_that_works() {
    for command in COMMANDS {
        // A new one for each, because `kh migrate new` leaves a file that somebody has to fill in.
        let folder = configured();
        fs::create_dir(folder.path().join("migrations")).unwrap();
        fs::write(folder.path().join("migrations/0001_init.sql"), "CREATE VIEW v AS SELECT 1;").unwrap();
        let text = help(command);
        let example = text.split_once("Example:\n  kh ").unwrap_or_else(|| panic!("no example: {text}")).1;
        let example = example.lines().next().unwrap().split(" > ").next().unwrap();
        assert!(example.starts_with(command.split(' ').next().unwrap()), "{command}: {example}");
        // Without a cluster and without Docker, code 1 is as good as it gets. A wrong example would give 65.
        kh(&folder).args(args(example)).assert().code(predicate::in_iter([0, 1]));
    }
}

#[test]
fn a_wrong_command_line_is_not_mistaken_for_doctor_findings() {
    let folder = configured();
    for line in
        ["", "node", "stats", "doctor --bogus", "node add", "upgrade latest", "backup prune --keep 0 --location x"]
    {
        kh(&folder).args(args(line)).assert().code(65).stdout("").stderr(contains("Error: "));
    }
    kh(&folder).arg("stats").assert().stderr(contains("'status'"));
    let json = kh(&folder).args(["stats", "--json"]).assert().code(65).stderr("").get_output().stdout.clone();
    let json: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!((&json["kind"], &json["exit_code"]), (&"usage".into(), &65.into()));
}

#[test]
fn the_loss_flags_are_refused_elsewhere() {
    let folder = configured();
    for line in ["node add --shard 1", "restart", "upgrade 26.8", "migrate apply"] {
        kh(&folder).args(args(line)).arg("--accept-unknown-parts").assert().code(65);
    }
    kh(&folder).args(args("node remove a --accept-unknown-parts --accept-unreplicated-loss")).assert().code(1);
}

#[test]
fn version_and_completions_need_no_config() {
    kh(&empty()).arg("--version").assert().code(0).stdout(contains(env!("CARGO_PKG_VERSION")));
    for shell in ["bash", "zsh", "fish", "elvish", "powershell"] {
        kh(&empty()).args(["completions", shell]).assert().code(0).stdout(contains("accept-unknown-parts"));
    }
}

#[test]
fn bash_can_use_its_completions() {
    let script = kh(&empty()).args(["completions", "bash"]).assert().code(0).get_output().stdout.clone();
    let folder = empty();
    fs::write(folder.path().join("kh.bash"), script).unwrap();
    // What bash does when somebody types `kh node re` and presses Tab.
    let tab = "source ./kh.bash && complete -p kh && COMP_WORDS=(kh node re) COMP_CWORD=2 && _kh kh re node && \
               echo \"${COMPREPLY[@]}\"";
    let output = Command::new("bash").args(["--norc", "-c", tab]).current_dir(&folder).output().unwrap();
    let words = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    assert!(words.contains("-F _kh") && words.ends_with("\nreplace remove\n"), "{words}");
}

#[test]
fn verbose_says_which_config_was_used() {
    let folder = configured();
    let line = contains("chose the cluster cluster=prod").and(contains("kh.toml"));
    kh(&folder).args(["status", "--verbose"]).assert().stderr(line);
    kh(&folder).arg("status").assert().stderr(contains("chose the cluster").not());
}

#[test]
fn what_a_library_warns_about_is_shown_only_when_asked() {
    let folder = configured();
    // The AWS library warns that it cannot read this, and goes on. What it finds then depends on the machine.
    let run = |flags: &[&str]| {
        kh(&folder).arg("status").args(flags).env("AWS_EC2_METADATA_DISABLED", "perhaps").assert().code(1)
    };
    run(&[]).stderr(contains("WARN").not().and(contains("Error: ")));
    run(&["--verbose"]).stderr(contains("WARN").and(contains("Error: ")));
}

#[test]
fn a_working_directory_that_was_removed_stops_only_what_needs_it() {
    let folder = configured();
    let config = folder.path().join("kh.toml");
    let run = |line: &str| {
        let mut command = assert_cmd::Command::new("sh");
        let gone = "mkdir -p gone && cd gone && rmdir ../gone && exec env PATH=/nowhere \"$@\"";
        command.args(["-c", gone, "sh"]).arg(assert_cmd::cargo::cargo_bin!("kh")).args(args(line));
        alone(&mut command, &folder);
        command.current_dir(&folder).timeout(PATIENCE).assert()
    };
    for line in ["--version", "--help", "completions bash"] {
        run(line).code(0);
    }
    // These words come after the config was read, so the folder was no obstacle.
    run("local status").code(1).stderr(contains(NO_DOCKER));
    let line = format!("status --json --config {}", config.display());
    run(&line).code(1).stderr("").stdout(contains(NO_REGION).and(contains(r#""event":"error""#)));
    let why = "cannot read the working directory: No such file or directory";
    run("status --json").code(1).stderr("").stdout(contains(why).and(contains(r#""event":"error""#)));
}

#[test]
fn a_config_problem_is_explained() {
    let folder = empty();
    kh(&folder).arg("status").assert().code(1).stdout("").stderr(contains("there is no kh.toml"));
    kh(&folder).args(["status", "--config", "x.toml"]).assert().code(1).stderr(contains("x.toml, which is not a file"));
    fs::write(folder.path().join("kh.toml"), CONFIG.replace("aws", "gcp")).unwrap();
    kh(&folder).arg("status").assert().code(1).stderr(contains("kh.toml, line 2: expected `aws` or `docker`"));
    fs::write(folder.path().join("kh.toml"), format!("{CONFIG}password = \"hunter2\"")).unwrap();
    for flags in [["--verbose", "--yes"], ["--verbose", "--json"]] {
        let output = kh(&folder).arg("status").args(flags).assert().code(1).get_output().clone();
        let all = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
        assert!(all.contains("write where to read the password") && !all.contains("hunter2"), "{all}");
    }
}

#[test]
fn the_config_file_comes_from_the_environment_or_the_home_folder() {
    let found = || contains(NO_REGION);
    let folder = empty();
    let home = folder.path().join(".config/keephouse");
    fs::create_dir_all(&home).unwrap();
    fs::write(home.join("kh.toml"), CONFIG).unwrap();
    kh(&folder).arg("status").assert().code(1).stderr(found());
    kh(&folder).arg("status").env("KH_CONFIG", "").assert().code(1).stderr(found());
    kh(&folder).arg("status").env("KH_CONFIG", "gone.toml").assert().code(1).stderr(contains("KH_CONFIG names"));
    kh(&folder).arg("status").env("XDG_CONFIG_HOME", folder.path()).assert().stderr(contains("there is no kh.toml"));
    // The standard says to ignore a relative path here.
    kh(&folder).arg("status").env("XDG_CONFIG_HOME", "elsewhere").assert().stderr(found());
    kh(&folder).args(["local", "status"]).env("KH_CONFIG", "gone.toml").assert().stderr(contains(NO_DOCKER));
}

// With a made-up cluster behind it

fn fake(folder: &TempDir, does: &str) -> Command {
    let mut command = Command::new(fake_path());
    command.current_dir(folder).env("FAKE", does).env_remove("KH_CONFIG").env("TERM", "xterm");
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

/// `cargo test --test process` does not build the example again, and an old one would hide a mistake in the new code.
fn fake_path() -> PathBuf {
    let path = assert_cmd::cargo::cargo_bin!("kh").with_file_name("examples").join("fake-kh");
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let sources = ["src", "examples", "tests/common"].map(|folder| last_change(&here.join(folder)));
    let built = path.metadata().and_then(|file| file.modified());
    assert!(
        built.is_ok_and(|built| sources.iter().all(|source| *source <= built)),
        "{} is missing or older than the code. Run all tests of this crate, or `cargo build --examples` first",
        path.display()
    );
    path
}

fn last_change(folder: &Path) -> SystemTime {
    let paths = fs::read_dir(folder).unwrap().map(|entry| entry.unwrap().path());
    let changes = paths.map(|p| if p.is_dir() { last_change(&p) } else { p.metadata().unwrap().modified().unwrap() });
    changes.max().unwrap()
}

/// Follows what a process prints, so that a test can act at the right moment.
struct Follow {
    seen: String,
    more: Receiver<Vec<u8>>,
}

impl Follow {
    fn new(mut stream: impl Read + Send + 'static) -> Self {
        let (send, more) = channel();
        std::thread::spawn(move || {
            let mut bytes = [0; 4096];
            while let Ok(n @ 1..) = stream.read(&mut bytes) {
                if send.send(bytes[..n].to_vec()).is_err() {
                    break;
                }
            }
        });
        Self { seen: String::new(), more }
    }

    fn until(&mut self, text: &str) {
        while !self.seen.contains(text) {
            let more = self.more.recv_timeout(PATIENCE);
            let more = more.unwrap_or_else(|e| panic!("no {text:?} ({e}) in: {}", self.seen));
            self.seen += &String::from_utf8_lossy(&more);
        }
    }

    fn rest(mut self) -> String {
        while let Ok(more) = self.more.recv_timeout(PATIENCE) {
            self.seen += &String::from_utf8_lossy(&more);
        }
        self.seen
    }
}

fn send(signal: &str, child: &Child) {
    let kill = format!("kill {signal} {}", child.id());
    assert!(Command::new("sh").args(["-c", &kill]).status().unwrap().success());
}

/// The exit code. A process that does not end is killed, so that the test fails instead of hanging too.
fn exit_code(mut child: Child) -> Option<i32> {
    let start = Instant::now();
    while start.elapsed() < PATIENCE {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    None
}

#[test]
fn a_signal_finishes_the_step_and_a_second_one_leaves() {
    let folder = configured();
    for (does, signal) in [("waits-for-stop", "-INT"), ("waits-for-stop", "-TERM"), ("hangs", "-INT")] {
        let line = "node replace ch-1-2 --yes --confirm ch-1-2";
        let mut child = fake(&folder, does).args(args(line)).spawn().unwrap();
        let mut out = Follow::new(child.stdout.take().unwrap());
        let err = Follow::new(child.stderr.take().unwrap());
        out.until("[2/5] Launch a machine like ch-1-2\n      working on it");
        send(signal, &child);
        out.until("stopping after this step: Launch a machine like ch-1-2");
        if does == "hangs" {
            send(signal, &child);
        }
        let (out, err) = (out.rest(), err.rest());
        assert_eq!(exit_code(child), Some(75), "{does} {signal}: {out}{err}");
        let last_words = if does == "hangs" { "may be half done" } else { "stopped before `copy`" };
        assert!(err.contains(last_words), "{does} {signal}: {err}");
        assert!(!out.contains("[3/5]"), "{out}");
    }
}

/// Fill a pipe to the last byte, so that the next write to it waits for a reader.
fn fill(mut pipe: &PipeWriter) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
    let _runtime = runtime.enter();
    // tokio makes the pipe non-blocking for everyone who holds it, until the last line here.
    let same = tokio::net::unix::pipe::Sender::from_owned_fd(pipe.try_clone().unwrap().into()).unwrap();
    while pipe.write(b"#").is_ok() {}
    same.into_blocking_fd().unwrap();
}

/// Read until `text` came for the second time, and then no further. The pipe stays open.
fn read_until_the_second(text: &'static str, mut pipe: PipeReader) -> PipeReader {
    let (send, done) = channel();
    std::thread::spawn(move || {
        let (mut seen, mut byte) = (String::new(), [0]);
        while seen.matches(text).count() < 2 && pipe.read(&mut byte).unwrap() == 1 {
            seen.push(byte[0].into());
        }
        let _ = send.send(pipe);
    });
    done.recv_timeout(PATIENCE).unwrap()
}

#[test]
fn ctrl_c_while_the_plan_waits_for_its_reader_changes_nothing() {
    let folder = configured();
    let (reader, writer) = pipe().unwrap();
    fill(&writer);
    let line = "node replace ch-1-2 --yes --confirm ch-1-2 --verbose";
    let mut child = fake(&folder, "").args(args(line)).stdout(writer).spawn().unwrap();
    let mut err = Follow::new(child.stderr.take().unwrap());
    // Now it listens for signals. Soon it waits for the reader, but the result must be the same if it does not yet.
    err.until("chose the cluster");
    std::thread::sleep(Duration::from_millis(300));
    send("-INT", &child);
    let code = exit_code(child);
    let (out, err) = (Follow::new(reader).rest(), err.rest());
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("stopped on request. Nothing was changed"), "{err}");
    assert!(!out.contains("[1/5]"), "{out}");
}

#[test]
fn a_reader_who_stopped_reading_does_not_hold_up_ctrl_c() {
    let folder = configured();
    for flags in ["", "--json"] {
        let line = format!("node replace ch-1-2 --yes --confirm ch-1-2 {flags}");
        let (reader, writer) = pipe().unwrap();
        let mut child = fake(&folder, "hangs").args(args(&line)).stdout(writer.try_clone().unwrap()).spawn().unwrap();
        let err = Follow::new(child.stderr.take().unwrap());
        // The second step never ends.
        let _reader = read_until_the_second("working on it", reader);
        fill(&writer);
        let start = Instant::now();
        while child.try_wait().unwrap().is_none() && start.elapsed() < PATIENCE {
            send("-INT", &child);
            std::thread::sleep(Duration::from_millis(200));
        }
        assert_eq!(exit_code(child), Some(75), "{flags}");
        let err = err.rest();
        assert!(err.contains("left at once, during `Launch a machine like ch-1-2`"), "{flags}: {err}");
    }
}

#[test]
fn without_a_terminal_kh_refuses_at_once() {
    let folder = configured();
    // The input stays open and silent, as in a CI job.
    let mut child = fake(&folder, "").args(["node", "replace", "ch-1-2"]).stdin(Stdio::piped()).spawn().unwrap();
    let _input = child.stdin.take();
    let err = Follow::new(child.stderr.take().unwrap()).rest();
    assert_eq!(exit_code(child), Some(65));
    assert!(err.contains("not a terminal") && err.contains("--yes --confirm ch-1-2"), "{err}");
}

/// Run `fake-kh` on a terminal of its own, 80 columns wide, with the `script` tool that macOS and Linux ship.
fn on_a_terminal(folder: &TempDir, line: &str) -> Command {
    // `exec`, so that Ctrl-C reaches no shell with an exit code of its own.
    let command = format!("stty rows 24 cols 80 && exec {} {line}", fake_path().display());
    let mut script = Command::new("script");
    if cfg!(target_os = "macos") {
        script.args(["-q", "/dev/null", "sh", "-c", &command]);
    } else {
        script.args(["-qec", &command, "/dev/null"]);
    }
    script.current_dir(folder).env("TERM", "xterm").env_remove("KH_CONFIG").env_remove("NO_COLOR");
    script.stdin(Stdio::piped()).stdout(Stdio::piped());
    script
}

#[test]
fn at_a_terminal_the_name_must_be_typed() {
    let folder = configured();
    for (typed, code, words) in [
        ("ch-1-2\n", 0, "All steps are done."),
        ("yes\n", 65, "Nothing was changed"),
        ("\u{3}", 1, "Nothing was changed"),
    ] {
        let mut child = on_a_terminal(&folder, "node replace ch-1-2").spawn().unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut out = Follow::new(child.stdout.take().unwrap());
        out.until("type ch-1-2:");
        input.write_all(typed.as_bytes()).unwrap();
        out.until(words);
        assert_eq!(exit_code(child), Some(code), "{typed:?}: {}", out.seen);
        assert_eq!(out.seen.contains("[1/5]"), code == 0);
    }
}

#[test]
fn a_question_needs_a_terminal_at_both_ends() {
    let folder = configured();
    fs::write(folder.path().join("answer"), "ch-1-2\n").unwrap();
    // The right answer is there both times, so a question would be answered.
    for line in ["node replace ch-1-2 | cat", "node replace ch-1-2 < answer"] {
        let mut child = on_a_terminal(&folder, line).spawn().unwrap();
        child.stdin.take().unwrap().write_all(b"ch-1-2\n").unwrap();
        let out = Follow::new(child.stdout.take().unwrap()).rest();
        assert!(exit_code(child).is_some());
        assert!(out.contains("nobody can be asked here") && !out.contains("[1/5]"), "{line}: {out}");
    }
}

#[test]
fn a_terminal_gets_its_own_width_and_colour() {
    let folder = configured();
    for (no_color, colour) in [(None, true), (Some("1"), false)] {
        let mut command = on_a_terminal(&folder, "node replace ch-1-2 --plan");
        let mut child = command.envs(no_color.map(|v| ("NO_COLOR", v))).spawn().unwrap();
        let _input = child.stdin.take();
        let mut out = Follow::new(child.stdout.take().unwrap());
        out.until("Nothing was changed.");
        assert_eq!(exit_code(child), Some(0));
        assert_eq!(out.seen.contains("\u{1b}[31m"), colour, "{}", out.seen);
        assert!(out.seen.contains("healthy and has all of\r\n    its data"), "wrapped at 80 columns: {}", out.seen);
    }
}
