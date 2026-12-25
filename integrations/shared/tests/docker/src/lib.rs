//! Servers in Docker for our own tests. All tests of a program share them, and they are removed when it ends. There are
//! five at most: one ClickHouse, one PostgreSQL, and a cluster of three.
//!
//! `KH_CLICKHOUSE` chooses the version of ClickHouse, `KH_TEST_PREFIX` the start of the containers' names.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "only tests use this")]

mod ledger;
mod program;
mod relay;

pub use ledger::{documented_rights, rights};
pub use program::{Done, ask_to_stop, end, ended, wait_until_it_says};
pub use relay::{Relay, SLOW};

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

pub fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// A name that nothing else on this machine has.
pub fn unique(what: &str) -> String {
    static NUMBER: AtomicU32 = AtomicU32::new(0);
    let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-app".into());
    format!("{base}-{what}-{}-{}", std::process::id(), NUMBER.fetch_add(1, Ordering::SeqCst))
}

/// Remove containers and networks when this process ends, however it ends: the input of the shell closes then.
fn remove_at_the_end(containers: &[&str], network: Option<&str>) {
    let mut script = format!("cat; docker rm -f -v {}", containers.join(" "));
    if let Some(network) = network {
        script = format!("{script}; docker network rm {network}");
    }
    let mut shell = Command::new("sh");
    shell.args(["-c", &script]).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null());
    std::mem::forget(shell.process_group(0).spawn().unwrap());
}

const LIMITS: [&str; 2] = ["--memory=1500m", "--cpus=2"];

/// The port on this machine. Docker gives another one each time a container starts.
fn port(container: &str, inside: &str) -> u16 {
    let ports = docker(&["port", container, inside]);
    ports.lines().next().unwrap().rsplit(':').next().unwrap().parse().unwrap()
}

fn wait_for(what: &str, mut is_ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !is_ready() {
        assert!(start.elapsed() < Duration::from_secs(120), "{what}: not there after two minutes");
        std::thread::sleep(Duration::from_millis(200));
    }
}

pub struct ClickHouse {
    pub container: String,
}

fn image() -> String {
    let version = std::env::var("KH_CLICKHOUSE").unwrap_or_else(|_| "26.8.74.6".into());
    format!("clickhouse/clickhouse-server:{version}")
}

/// One server, whose user `default` may do everything and has no password.
pub fn clickhouse() -> &'static ClickHouse {
    &ONE.0
}

/// The text of the only certificate that vouches for the server of [`clickhouse`] when it talks TLS.
pub fn ca() -> &'static str {
    &ONE.1
}

static ONE: LazyLock<(ClickHouse, String)> = LazyLock::new(|| {
    let ([key, certificate], ca) = certificates();
    let config = "<clickhouse><https_port>8443</https_port><openSSL><server>
<certificateFile>/server.pem</certificateFile><privateKeyFile>/server.key</privateKeyFile>
<caConfig remove=\"1\"/><dhParamsFile remove=\"1\"/><verificationMode>none</verificationMode></server></openSSL></clickhouse>";
    let files = [
        ("/server.pem", certificate.as_str()),
        ("/server.key", key.as_str()),
        ("/etc/clickhouse-server/config.d/zz-tls.xml", config),
    ];
    let server = ClickHouse::create(&unique("ch"), "ch", &[], &files);
    remove_at_the_end(&[&server.container], None);
    server.start();
    (server, ca)
});

const SERVER: &str = "<clickhouse><listen_host>0.0.0.0</listen_host>
<max_server_memory_usage>1800000000</max_server_memory_usage><mark_cache_size>50000000</mark_cache_size>
<trace_log remove=\"1\"/><text_log remove=\"1\"/><metric_log remove=\"1\"/><asynchronous_metric_log remove=\"1\"/>
<processors_profile_log remove=\"1\"/></clickhouse>";

const USERS: &str =
    "<clickhouse><users><default><access_management>1</access_management></default></users></clickhouse>";

impl ClickHouse {
    /// `files` are their paths in the container and what they hold.
    fn create(name: &str, host: &str, more: &[&str], files: &[(&str, &str)]) -> Self {
        let image = image();
        let mut args = vec!["create", "--name", name, "--hostname", host, "-p", "127.0.0.1::8123"];
        args.extend(["-p", "127.0.0.1::8443", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"]);
        args.extend(LIMITS.iter().chain(more));
        args.push(&image);
        docker(&args);
        let common =
            [("/etc/clickhouse-server/config.d/zz.xml", SERVER), ("/etc/clickhouse-server/users.d/zz.xml", USERS)];
        for (path, text) in common.iter().chain(files) {
            put(name, path, text);
        }
        Self { container: name.to_owned() }
    }

    pub fn start(&self) {
        docker(&["start", &self.container]);
        wait_for(&self.container, || self.ask("default", "SELECT 1").is_ok_and(|answer| answer == "1"));
    }

    pub fn kill(&self) {
        docker(&["kill", &self.container]);
    }

    /// It still takes connections then, and answers nothing.
    pub fn freeze(&self) {
        docker(&["pause", &self.container]);
    }

    pub fn thaw(&self) {
        if docker(&["inspect", "-f", "{{.State.Paused}}", &self.container]) == "true" {
            docker(&["unpause", &self.container]);
        }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", port(&self.container, "8123/tcp"))
    }

    pub fn https(&self) -> String {
        format!("https://localhost:{}", port(&self.container, "8443/tcp"))
    }

    /// What a statement answers, as tab-separated text.
    pub fn sql(&self, database: &str, sql: &str) -> String {
        self.ask(database, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    fn ask(&self, database: &str, sql: &str) -> Result<String, String> {
        let port = std::panic::catch_unwind(|| port(&self.container, "8123/tcp")).map_err(|_| "no port".to_owned())?;
        let request = || -> std::io::Result<String> {
            let mut stream = TcpStream::connect(("127.0.0.1", port))?;
            stream.set_read_timeout(Some(Duration::from_secs(60)))?;
            let length = sql.len();
            write!(stream, "POST /?database={database} HTTP/1.0\r\nContent-Length: {length}\r\n\r\n{sql}")?;
            let mut text = String::new();
            stream.read_to_string(&mut text).map(|_| text)
        };
        let answer = request().map_err(|e| e.to_string())?;
        let (head, body) = answer.split_once("\r\n\r\n").ok_or("no answer")?;
        if head.starts_with("HTTP/1.0 200") { Ok(body.trim_end().to_owned()) } else { Err(body.to_owned()) }
    }

    /// A new, empty database.
    pub fn database(&self) -> String {
        let name = unique("db").replace('-', "_");
        self.sql("default", &format!("CREATE DATABASE {name}"));
        name
    }
}

fn put(container: &str, path: &str, text: &str) {
    let file = std::env::temp_dir().join(unique("file"));
    std::fs::write(&file, text).unwrap();
    std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    docker(&["cp", "-q", file.to_str().unwrap(), &format!("{container}:{path}")]);
    std::fs::remove_file(&file).unwrap();
}

/// A key and a certificate for `localhost`, and the certificate of who has signed it.
fn certificates() -> ([String; 2], String) {
    let folder = std::env::temp_dir().join(unique("tls"));
    std::fs::create_dir(&folder).unwrap();
    let openssl = |args: &[&str]| {
        let output = Command::new("openssl").args(args).current_dir(&folder).output().unwrap();
        assert!(output.status.success(), "openssl {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    };
    let key = ["req", "-newkey", "rsa:2048", "-nodes"];
    openssl(
        &[&key[..], &["-x509", "-days", "2", "-subj", "/CN=Test CA", "-keyout", "ca.key", "-out", "ca.pem"]].concat(),
    );
    openssl(&[&key[..], &["-subj", "/CN=localhost", "-keyout", "server.key", "-out", "server.csr"]].concat());
    std::fs::write(folder.join("names"), "subjectAltName=DNS:localhost\n").unwrap();
    let sign = ["x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial"];
    openssl(&[&sign[..], &["-days", "2", "-extfile", "names", "-out", "server.pem"]].concat());
    let read = |name: &str| std::fs::read_to_string(folder.join(name)).unwrap();
    let made = (["server.key", "server.pem"].map(read), read("ca.pem"));
    std::fs::remove_dir_all(&folder).unwrap();
    made
}

/// Two replicas of one shard, as the cluster `main`, and a Keeper.
pub struct Cluster {
    pub hosts: [ClickHouse; 2],
    keeper: String,
}

/// The cluster, for one test at a time, because tests stop its hosts. Both are up when a test gets it.
pub fn cluster() -> (MutexGuard<'static, ()>, &'static Cluster) {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    static CLUSTER: LazyLock<Cluster> = LazyLock::new(create_cluster);
    let turn = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    for host in &CLUSTER.hosts {
        host.thaw();
        host.start();
        wait_for("Keeper", || host.ask("default", "SELECT count() FROM system.zookeeper WHERE path = '/'").is_ok());
    }
    (turn, &CLUSTER)
}

impl Cluster {
    /// Throw away what waits for hosts in the queue of ON CLUSTER, as ClickHouse does after a week. It looks until
    /// nothing is left, because the client ends with 0 even if Keeper has refused.
    pub fn expire_queue(&self) {
        const QUEUE: &str = "/clickhouse/task_queue/ddl";
        let keeper = |command: &str| {
            let client = ["exec", &self.keeper, "clickhouse", "keeper-client", "-h", "k", "-p", "9181", "-q", command];
            let output = Command::new("docker").args(client).output().unwrap();
            let is_done = output.status.success() && output.stderr.is_empty();
            is_done.then(|| String::from_utf8(output.stdout).unwrap())
        };
        wait_for("a queue without entries", || {
            let Some(names) = keeper(&format!("ls '{QUEUE}'")) else { return false };
            let entries: Vec<&str> = names.split_whitespace().filter(|name| name.starts_with("query-")).collect();
            for entry in &entries {
                keeper(&format!("rmr '{QUEUE}/{entry}'"));
            }
            entries.is_empty()
        });
    }
}

fn create_cluster() -> Cluster {
    let network = unique("net");
    let names = ["k", "ch1", "ch2"].map(|host| format!("{network}-{host}"));
    remove_at_the_end(&names.each_ref().map(String::as_str), Some(&network));
    docker(&["network", "create", &network]);
    let image = image();
    let mut keeper = vec!["create", "--name", &names[0], "--network", &network, "--network-alias", "k"];
    keeper.extend(LIMITS.iter().chain(&["--entrypoint", "clickhouse-keeper", &image, "--config-file=/k.xml"]));
    docker(&keeper);
    put(
        &names[0],
        "/k.xml",
        "<clickhouse><logger><level>warning</level><console>1</console></logger><listen_host>0.0.0.0</listen_host><keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/keeper/log</log_storage_path>
<snapshot_storage_path>/keeper/snapshots</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>k</hostname><port>9234</port></server></raft_configuration>
</keeper_server></clickhouse>",
    );
    docker(&["start", &names[0]]);
    let hosts = [1, 2].map(|number| {
        let host = format!("ch{number}");
        let config = format!(
            "<clickhouse><interserver_http_host>{host}</interserver_http_host>
<zookeeper><node><host>k</host><port>9181</port></node></zookeeper>
<macros><shard>01</shard><replica>{host}</replica></macros>
<distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
<remote_servers><main><shard><internal_replication>true</internal_replication>
<replica><host>ch1</host><port>9000</port></replica><replica><host>ch2</host><port>9000</port></replica>
</shard></main></remote_servers></clickhouse>"
        );
        let network = ["--network", &network, "--network-alias", &host];
        let files = [("/etc/clickhouse-server/config.d/zz-cluster.xml", config.as_str())];
        ClickHouse::create(&names[number], &host, &network, &files)
    });
    let [keeper, ..] = names;
    Cluster { hosts, keeper }
}

/// The address of a new database on a PostgreSQL server.
pub fn postgres() -> String {
    static SERVER: LazyLock<String> = LazyLock::new(|| {
        let name = unique("pg");
        let mut args = vec!["create", "--name", &name, "-p", "127.0.0.1::5432"];
        args.extend(LIMITS.iter().chain(&["-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:18-alpine"]));
        docker(&args);
        remove_at_the_end(&[&name], None);
        docker(&["start", &name]);
        // Over TCP: while the image sets itself up, the server answers on its socket only.
        let is_ready = ["exec", &name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres"];
        wait_for("PostgreSQL", || Command::new("docker").args(is_ready).output().unwrap().status.success());
        name
    });
    let database = unique("sql").replace('-', "_");
    docker(&["exec", &SERVER, "psql", "-q", "-U", "postgres", "-c", &format!("CREATE DATABASE {database}")]);
    format!("postgresql://postgres@127.0.0.1:{}/{database}", port(&SERVER, "5432/tcp"))
}
