//! Containers for tests. All names begin with [`PREFIX`], and all are removed when the test ends.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use keephouse_bootstrap::NodeFile;
use keephouse_core::exec::Output;
pub use keephouse_testkit::docker::blocking::{docker, docker_ok};

pub const PREFIX: &str = "kh-test-bootstrap-";

/// Leave the containers of a failed test for a look at them. The next run replaces them.
pub fn keep() -> bool {
    std::env::var_os("KEEP_CONTAINERS").is_some()
}

pub struct Network(pub String);

impl Network {
    pub fn new(name: &str) -> Self {
        let name = format!("{PREFIX}{name}");
        docker(&["network", "rm", &name], "");
        docker_ok(&["network", "create", &name]);
        Self(name)
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        docker(&["network", "rm", &self.0], "");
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
        docker(&["rm", "-f", "-v", &name], "");
        let limits = ["create", "--memory=1500m", "--cpus=2", "--name", &name];
        docker_ok(&[&limits, options, &[image], command].concat());
        Self { name, cleanup: None }
    }

    pub fn start(&self) {
        docker_ok(&["start", &self.name]);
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
        docker_ok(&["cp", "-q", &format!("{}/.", folder.path().display()), &format!("{}:/", self.name)]);
    }

    /// Write a file as `put_file` would.
    pub fn put(&self, file: &NodeFile) {
        let script = format!(
            "mkdir -p \"$(dirname {0})\" && cat >{0}.new && chmod {1:o} {0}.new && chown {2} {0}.new && mv {0}.new {0}",
            file.path, file.mode, file.owner
        );
        let output = self.run(&script, &file.contents);
        assert!(output.success(), "{}: {}", file.path, output.stderr);
    }

    /// Run a script as root, with `input` on its standard input.
    pub fn run(&self, script: &str, input: &str) -> Output {
        docker(&["exec", "-i", "-u", "0", &self.name, "bash", "-c", script], input)
    }

    /// Run a script that must succeed, and return what it printed.
    pub fn sh(&self, script: &str) -> String {
        let output = self.run(script, "");
        assert!(output.success(), "{}: {script}\n{}\n{}", self.name, output.stdout, output.stderr);
        output.stdout.trim_end().to_owned()
    }

    pub fn succeeds(&self, script: &str) -> bool {
        self.run(script, "").success()
    }

    /// The query's result, or the error it gives.
    pub fn sql(&self, query: &str) -> Result<String, String> {
        let output = self.run("clickhouse-client --config-file /etc/keephouse/client.xml", query);
        if output.success() { Ok(output.stdout.trim_end().to_owned()) } else { Err(output.stderr) }
    }

    pub fn is_running(&self) -> bool {
        docker_ok(&["inspect", "-f", "{{.State.Running}}", &self.name]) == "true"
    }

    /// What the server complained about, also when it runs no longer.
    pub fn log(&self) -> String {
        let folder = tempfile::tempdir().unwrap();
        let (from, to) =
            (format!("{}:/var/log/clickhouse-server/clickhouse-server.err.log", self.name), folder.path().join("log"));
        docker(&["cp", "-q", "-L", &from, to.to_str().unwrap()], "");
        std::fs::read_to_string(to).unwrap_or_else(|error| format!("no log: {error}"))
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        if let Some(script) = self.cleanup {
            self.run(script, "");
        }
        if !keep() {
            docker(&["rm", "-f", "-v", &self.name], "");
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
    docker_ok(&["build", "-q", "-t", &tag, "-f", &format!("{folder}/{distro}.Dockerfile"), folder]);
    tag
}
