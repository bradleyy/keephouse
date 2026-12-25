//! Containers for tests. All names begin with [`PREFIX`], and all are removed when the test ends.

use std::io::Write as _;
use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use keephouse_bootstrap::NodeFile;

pub const PREFIX: &str = "kh-test-bootstrap-";

/// Run `docker` and return what it printed.
pub fn docker<const N: usize>(args: [&str; N]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim_end().to_owned()
}

fn remove(kind: &[&str], name: &str) {
    let _ = Command::new("docker").args(kind).arg(name).output();
}

/// Leave the containers of a failed test for a look at them. The next run replaces them.
pub fn keep() -> bool {
    std::env::var_os("KEEP_CONTAINERS").is_some()
}

pub struct Network(pub String);

impl Network {
    pub fn new(name: &str) -> Self {
        let name = format!("{PREFIX}{name}");
        remove(&["network", "rm"], &name);
        docker(["network", "create", &name]);
        Self(name)
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        remove(&["network", "rm"], &self.0);
    }
}

pub struct Container {
    pub name: String,
    /// Run before the container is removed, for what would outlive it.
    pub cleanup: Option<&'static str>,
}

impl Container {
    /// `options` go before the image, `command` after it. The container does not run yet.
    pub fn create(name: &str, options: &[&str], image: &str, command: &[&str]) -> Self {
        let name = format!("{PREFIX}{name}");
        remove(&["rm", "-f", "-v"], &name);
        let output = Command::new("docker")
            .args(["create", "--memory=1500m", "--cpus=2", "--name", &name])
            .args(options)
            .arg(image)
            .args(command)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        Self { name, cleanup: None }
    }

    pub fn start(&self) {
        docker(["start", &self.name]);
    }

    /// Copy files into the container, running or not. Everybody can read them.
    pub fn copy(&self, files: &[NodeFile]) {
        use std::os::unix::fs::PermissionsExt as _;

        let folder = tempfile::tempdir().unwrap();
        for file in files {
            let path = folder.path().join(file.path.trim_start_matches('/'));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, &file.contents).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(file.mode | 0o444)).unwrap();
        }
        docker(["cp", "-q", &format!("{}/.", folder.path().display()), &format!("{}:/", self.name)]);
    }

    /// Write a file as `put_file` would.
    pub fn put(&self, file: &NodeFile) {
        let script = format!(
            "mkdir -p \"$(dirname {0})\" && cat >{0}.new && chmod {1:o} {0}.new && chown {2} {0}.new && mv {0}.new {0}",
            file.path, file.mode, file.owner
        );
        let output = self.run(&script, &file.contents);
        assert!(output.status.success(), "{}: {}", file.path, String::from_utf8_lossy(&output.stderr));
    }

    /// Run a script as root, with `input` on its standard input.
    pub fn run(&self, script: &str, input: &str) -> Output {
        let mut child = Command::new("docker")
            .args(["exec", "-i", "-u", "0", &self.name, "bash", "-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // The script may end without reading its input.
        let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
        child.wait_with_output().unwrap()
    }

    /// Run a script that must succeed, and return what it printed.
    pub fn sh(&self, script: &str) -> String {
        let output = self.run(script, "");
        let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        assert!(output.status.success(), "{}: {script}\n{stdout}\n{stderr}", self.name);
        stdout.trim_end().to_owned()
    }

    pub fn succeeds(&self, script: &str) -> bool {
        self.run(script, "").status.success()
    }

    /// The query's result, or the error it gives.
    pub fn sql(&self, query: &str) -> Result<String, String> {
        let output = self.run("clickhouse-client --config-file /etc/keephouse/client.xml", query);
        if output.status.success() {
            Ok(String::from_utf8(output.stdout).unwrap().trim_end().to_owned())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).into_owned())
        }
    }

    pub fn is_running(&self) -> bool {
        docker(["inspect", "-f", "{{.State.Running}}", &self.name]) == "true"
    }

    /// What the server complained about, also when it runs no longer.
    pub fn log(&self) -> String {
        let folder = tempfile::tempdir().unwrap();
        let (from, to) =
            (format!("{}:/var/log/clickhouse-server/clickhouse-server.err.log", self.name), folder.path().join("log"));
        let _ = Command::new("docker").args(["cp", "-q", "-L", &from]).arg(&to).output();
        std::fs::read_to_string(to).unwrap_or_else(|error| format!("no log: {error}"))
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        if let Some(script) = self.cleanup {
            self.run(script, "");
        }
        if !keep() {
            remove(&["rm", "-f", "-v"], &self.name);
        }
    }
}

/// Wait for the other tests that use this lock, also when one of them failed.
pub fn turn(lock: &'static Mutex<()>) -> MutexGuard<'static, ()> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Look twice a second until `ready` says yes.
pub fn wait(what: &str, limit: Duration, mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < limit, "waited {limit:?} for {what}");
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// The official image of an exact version, with a shell.
pub fn server_image(version: &str) -> String {
    // The plain 26.12 image has none.
    let suffix = if version.starts_with("26.12") { "-ubuntu" } else { "" };
    format!("clickhouse/clickhouse-server:{version}{suffix}")
}

/// Build the image of a fresh machine. Docker's cache makes this quick after the first time.
pub fn machine_image(distro: &str) -> String {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/docker");
    let tag = format!("{PREFIX}img:{distro}");
    docker(["build", "-q", "-t", &tag, "-f", &format!("{folder}/{distro}.Dockerfile"), folder]);
    tag
}
