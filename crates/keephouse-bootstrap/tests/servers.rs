//! The configuration on real servers of every supported line: two Keepers and two ClickHouse servers.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::sync::Mutex;
use std::time::Duration;

use common::docker::{Container, Network, docker, server_image as image, turn, wait};
use common::{member, new_nodes, server, spec};
use keephouse_bootstrap::{
    ADMIN_HTTP_PORT, Layout, NodeFile, NodeSpec, OLD_JOINS, ServerSpec, compatibility_pin, keeper_compatibility_pin,
};
use keephouse_core::config::{NewNodes, SqlObjects};

/// A replica name with every character that means something in XML, SQL or a shell.
const HOSTILE: &str = r#"r2 <replica>&"it's" $(id) `id` é"#;

const START: Duration = Duration::from_secs(180);

struct Cluster {
    keepers: [Container; 2],
    ch1: Container,
    ch2: Container,
    layout: Layout,
    stranger: Container,
    _network: Network,
}

/// Servers `ch1` and `ch2` as two replicas, and whatever else is in `more`.
fn servers(more: &[(&str, &str)], keepers: [String; 2]) -> Layout {
    let nodes: Vec<_> = [("ch1", "1"), ("ch2", "1")].iter().chain(more).map(|(h, s)| server(h, s)).collect();
    let [k1, k2] = keepers;
    Layout::new("main", &nodes, &[member(1, &k1), member(2, &k2)]).unwrap()
}

fn node(layout: &Layout, version: &str, host: &str, replica: &str) -> NodeSpec {
    let template = spec(layout.clone());
    let server = template.server.clone().unwrap();
    NodeSpec {
        host: host.into(),
        version: version.parse().unwrap(),
        server: Some(ServerSpec { replica: replica.into(), ..server }),
        ..template
    }
}

/// What the image can use: the configuration, and the script that makes keephouse's account.
fn files(spec: &NodeSpec) -> Vec<NodeFile> {
    let used = ["/etc/clickhouse-server/", "/etc/clickhouse-keeper/", "/usr/local/lib/keephouse/node-install"];
    spec.files().unwrap().into_iter().filter(|file| used.iter().any(|path| file.path.starts_with(path))).collect()
}

/// What `/usr/local/lib/keephouse/secrets` writes on EC2.
fn secrets_file() -> NodeFile {
    let contents = "<clickhouse>
    <interserver_http_credentials hide_in_preprocessed=\"1\">
        <user>interserver</user>
        <password>interserver-&lt;&amp;&gt;&quot;&#39;-secret</password>
    </interserver_http_credentials>
    <remote_servers><main><secret hide_in_preprocessed=\"1\">cluster-]]&gt;-secret</secret></main></remote_servers>
</clickhouse>
";
    NodeFile {
        path: "/etc/clickhouse-server/config.d/zz-keephouse-secrets.xml",
        contents: contents.into(),
        mode: 0o400,
        owner: "clickhouse:clickhouse",
    }
}

fn start_server(name: &str, network: &Network, spec: &NodeSpec, more: &[NodeFile]) -> Container {
    // make_admin is taken from the script that a node runs.
    let command = "source <(sed -n '/^make_admin() {/,/^}/p' /usr/local/lib/keephouse/node-install)
        ADMIN=/etc/clickhouse-server/users.d/20-keephouse-admin.xml CLIENT=/etc/keephouse/client.xml
        mkdir -p /etc/keephouse && make_admin && exec /entrypoint.sh";
    let host = &spec.host;
    let options = [
        "--network",
        &network.0,
        "--network-alias",
        host,
        "--hostname",
        host,
        "--entrypoint",
        "bash",
        "-e",
        "CLICKHOUSE_SKIP_USER_SETUP=1",
        // The configuration keeps 10 GiB free, and the machine that runs the tests may have less.
        "--tmpfs=/var/lib/clickhouse:size=20g",
    ];
    let container = Container::create(name, &options, &image(&spec.version.to_string()), &["-c", command]);
    container.copy(&files(spec));
    container.copy(&[secrets_file()]);
    container.copy(more);
    container.start();
    container
}

fn wait_for_server(server: &Container) {
    wait("the server to answer", START, || {
        assert!(server.is_running(), "{} stopped: {}", server.name, server.log());
        server.sql("SELECT 1").is_ok()
    });
}

impl Cluster {
    fn start(version: &str) -> Self {
        let tag = format!("s{}", version.replace('.', "-"));
        let network = Network::new(&tag);
        let layout = servers(&[], ["k1".into(), "k2".into()]);
        let keepers = [(1, "k1"), (2, "k2")].map(|(id, host)| {
            let spec = NodeSpec { server: None, keeper_id: Some(id), ..node(&layout, version, host, "-") };
            let command = "mkdir -p /var/log/clickhouse-keeper && exec clickhouse keeper --config-file=/etc/clickhouse-keeper/keeper_config.xml";
            let options = ["--network", &network.0, "--network-alias", host, "--hostname", host, "--entrypoint", "bash"];
            let keeper = Container::create(&format!("{tag}-{host}"), &options, &image(version), &["-c", command]);
            keeper.copy(&files(&spec));
            keeper.start();
            keeper
        });
        // systemd starts a server again when it gave up on Keeper. Docker does not.
        for keeper in &keepers {
            wait("the Keepers to elect a leader", START, || four_letters(keeper, "srvr").contains("Mode: "));
        }
        let ch1 = start_server(&format!("{tag}-ch1"), &network, &node(&layout, version, "ch1", "ch1"), &[]);
        // This one also has the setting for a mixed cluster, and serves metrics.
        let second =
            NodeSpec { settings: NewNodes { metrics: true, ..new_nodes() }, ..node(&layout, version, "ch2", HOSTILE) };
        let pin = compatibility_pin("26.3.84.3".parse().unwrap(), "default", true, second.version);
        let ch2 = start_server(&format!("{tag}-ch2"), &network, &second, &[pin]);
        let options = ["--network", &network.0, "--entrypoint", "sleep"];
        let stranger = Container::create(&format!("{tag}-stranger"), &options, &image(version), &["infinity"]);
        stranger.start();
        for server in [&ch1, &ch2] {
            wait_for_server(server);
        }
        Self { keepers, ch1, ch2, layout, stranger, _network: network }
    }

    fn ask(&self, query: &str) -> String {
        self.ch1.sql(query).unwrap_or_else(|error| panic!("{query}: {error}"))
    }

    fn ask2(&self, query: &str) -> String {
        self.ch2.sql(query).unwrap_or_else(|error| panic!("{query}: {error}"))
    }
}

/// Whether a TCP connection can be made. Works without any tool in the image.
fn connects(from: &Container, host: &str, port: u16) -> bool {
    from.succeeds(&format!("timeout 5 bash -c 'exec 3<>/dev/tcp/{host}/{port}'"))
}

fn check(version: &str) {
    // Each run has five containers.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let _turn = turn(&ONE_AT_A_TIME);

    let cluster = Cluster::start(version);
    let started = cluster.ask("SELECT toString(now() - uptime())");
    assert_eq!(cluster.ask("SELECT version()"), version);

    keeper(&cluster);
    settings(&cluster);
    ports(&cluster);
    accounts(&cluster);
    replication(&cluster);
    log_tables(&cluster);
    secrets_stay_out_of_sight(&cluster);
    pinned(&cluster);
    pinned_keeper(&cluster);
    layout_change(&cluster);
    // All of this without a restart.
    let uptime: u64 = cluster.ask("SELECT uptime()").parse().unwrap();
    assert!(uptime > 0 && cluster.ask("SELECT toString(now() - uptime())")[..15] == started[..15], "restarted");
    no_complaints(&cluster);
    without_keeper(&cluster, version);
}

/// Keeper's answer to one of its short commands, or nothing.
fn four_letters(keeper: &Container, command: &str) -> String {
    keeper.sh(&format!("exec 3<>/dev/tcp/127.0.0.1/9181 && printf {command} >&3 && timeout 10 cat <&3 || true"))
}

fn keeper(cluster: &Cluster) {
    let [k1, _] = &cluster.keepers;
    let command = |text: &str| four_letters(k1, text);
    let client = |query: &str| k1.sh(&format!("clickhouse keeper-client -h 127.0.0.1 -p 9181 -q \"{query}\" 2>&1"));
    assert!(command("conf").contains("server_id=1"), "{}", command("conf"));
    assert_eq!(command("rcvr"), "", "anybody could force a new quorum");
    assert!(command("mntr").contains("zk_server_state"));
    let members = client("get '/keeper/config'");
    assert!(members.contains("server.1=k1:9234;participant") && members.contains("server.2=k2:9234;participant"));
    // Refused, but understood: with reconfiguration off the answer is "Unimplemented".
    assert!(client("reconfig remove '77'").contains("Bad arguments"), "{}", client("reconfig remove '77'"));
}

fn settings(cluster: &Cluster) {
    let setting = |name: &str| cluster.ask(&format!("SELECT value FROM system.server_settings WHERE name = '{name}'"));
    assert_eq!(setting("shutdown_wait_unfinished"), "120");
    assert_eq!(setting("shutdown_wait_unfinished_queries"), "1");
    assert_eq!(setting("display_secrets_in_show_and_select"), "1");
    assert_eq!(cluster.ask("SELECT keep_free_space FROM system.disks WHERE name = 'default'"), "10737418240");
    assert_eq!(cluster.ask("SELECT getMacro('cluster'), getMacro('shard'), getMacro('replica')"), "main\t1\tch1");
    // An odd name arrives unchanged. The client escapes the quote in its output.
    assert_eq!(cluster.ask2("SELECT getMacro('replica') FORMAT TSVRaw"), HOSTILE);
}

fn ports(cluster: &Cluster) {
    let (ch1, stranger) = (&cluster.ch1, &cluster.stranger);
    for (port, open) in [
        (8123, true),
        (9000, true),
        (9009, true),
        (8124, false),
        (9001, false),
        (9004, false),
        (9005, false),
        (9363, false),
    ] {
        assert_eq!(connects(stranger, "ch1", port), open, "port {port} of ch1 from another machine");
    }
    assert!(connects(stranger, "ch2", 9363), "metrics were asked for on ch2");
    let ping = |port: u16| ch1.run(&format!("wget -qO- http://127.0.0.1:{port}/ping"), "").stdout == b"Ok.\n";

    // A drained node: clients are out, keephouse is not.
    let drained = || !connects(stranger, "ch1", 8123) && !connects(stranger, "ch1", 9000);
    cluster.ask("SYSTEM STOP LISTEN HTTP");
    cluster.ask("SYSTEM STOP LISTEN TCP");
    wait("the client ports to close", Duration::from_secs(20), drained);
    assert!(ping(ADMIN_HTTP_PORT));
    assert_eq!(cluster.ask("SELECT 'still here'"), "still here");
    assert!(connects(stranger, "ch1", 9009), "replication goes on");

    // Writing the cluster file lets clients in again, as its documentation says.
    ch1.put(&servers(&[("ch9", "2")], ["k1".into(), "k2".into()]).cluster_file());
    let known =
        "SELECT groupArray(host_name) FROM (SELECT host_name FROM system.clusters WHERE cluster = 'main' ORDER BY 1)";
    wait("the reload to open the ports", Duration::from_secs(60), || {
        cluster.ask(known) == "['ch1','ch2','ch9']" && !drained()
    });
    ch1.put(&cluster.layout.cluster_file());
    // As long as the server knows ch9, ON CLUSTER would wait for it.
    wait("the old layout", Duration::from_secs(60), || cluster.ask(known) == "['ch1','ch2']");
    cluster.ask("SYSTEM START LISTEN HTTP");
    cluster.ask("SYSTEM START LISTEN TCP");
    wait("the client ports to open", Duration::from_secs(20), || ping(8123) && connects(stranger, "ch1", 9000));
}

fn accounts(cluster: &Cluster) {
    let login = |host: &str, user: &str, password: &str| {
        cluster.stranger.succeeds(&format!(
            "CLICKHOUSE_PASSWORD='{password}' clickhouse-client --host {host} --user '{user}' -q 'SELECT 1'"
        ))
    };
    assert!(!login("ch1", "default", ""), "the open account of the package is still there");
    let password = cluster.ch1.sh("sed -n 's/.*<password>\\(.*\\)<.password>.*/\\1/p' /etc/keephouse/client.xml");
    assert_eq!(password.len(), 64);
    assert!(!login("ch1", "keephouse_admin", &password), "the local account works from other machines");
    assert_eq!(cluster.ch1.sh("stat -c '%U %a' /etc/keephouse/client.xml"), "root 600");
    assert!(cluster.ch1.sql("CREATE USER nobody IDENTIFIED WITH no_password").is_err());

    // Users, functions and named collections made on one server are on the other one.
    cluster.ask("CREATE USER app IDENTIFIED BY 'app-password'");
    cluster.ask("GRANT ALL ON *.* TO app WITH GRANT OPTION");
    cluster.ask("CREATE FUNCTION plus_one AS (x) -> x + 1");
    cluster.ask("CREATE NAMED COLLECTION bucket AS secret_access_key = 'named-secret'");
    // ON CLUSTER is not needed for them, and must not make them fail.
    cluster.ask("CREATE USER everywhere ON CLUSTER main IDENTIFIED BY 'app-password'");
    cluster.ask("GRANT ON CLUSTER main SELECT ON *.* TO everywhere");
    cluster.ask("CREATE FUNCTION plus_two ON CLUSTER main AS (x) -> x + 2");
    cluster.ask("CREATE NAMED COLLECTION other ON CLUSTER main AS a = 'b'");
    wait("the user to reach ch2", Duration::from_secs(20), || login("ch2", "app", "app-password"));
    wait("the rest to reach ch2", Duration::from_secs(20), || {
        cluster.ch2.sql("SELECT plus_one(1), plus_two(1), collection['secret_access_key'], (SELECT count() FROM system.users WHERE name = 'everywhere') FROM system.named_collections WHERE name = 'bucket' SETTINGS format_display_secrets_in_show_and_select = 1").as_deref()
            == Ok("2\t3\tnamed-secret\t1")
    });
}

fn replication(cluster: &Cluster) {
    cluster.ask("CREATE TABLE default.r ON CLUSTER main (x UInt32) ENGINE = ReplicatedMergeTree ORDER BY x");
    cluster.ask("INSERT INTO default.r SELECT number FROM numbers(1000)");
    // Fetched from ch1 with the interserver password.
    cluster.ask2("SYSTEM SYNC REPLICA default.r");
    assert_eq!(cluster.ask2("SELECT count() FROM default.r"), "1000");
    // The account works only on the machine itself, so this needs the cluster's secret.
    assert_eq!(cluster.ask("SELECT hostName() FROM clusterAllReplicas(main, system.one) ORDER BY 1"), "ch1\nch2");
    let status =
        cluster.stranger.sh("wget -S -qO- 'http://ch1:9009/?endpoint=x' 2>&1 | grep -o 'HTTP/1.1 [0-9]*' | head -1");
    assert_eq!(status, "HTTP/1.1 401", "anybody can fetch parts");
}

fn log_tables(cluster: &Cluster) {
    cluster.ask("SYSTEM FLUSH LOGS");
    let tables = "SELECT name FROM system.tables WHERE database = 'system' AND engine LIKE '%MergeTree'";
    assert_eq!(
        cluster.ask(&format!("{tables} AND name != 'crash_log' AND create_table_query NOT LIKE '%TTL %'")),
        "",
        "log tables that grow for ever"
    );
    let all = cluster.ask(tables);
    for expected in ["query_log", "opentelemetry_span_log", "asynchronous_metric_log", "zookeeper_connection_log"] {
        assert!(all.lines().any(|name| name == expected), "{expected} is missing from {all}");
    }
}

fn secrets_stay_out_of_sight(cluster: &Cluster) {
    // As the file has them, and as ClickHouse has them.
    let found = cluster.ch1.run(
        "grep -rlE 'interserver-.*-secret|cluster-.*-secret' /var/lib/clickhouse/preprocessed_configs /var/log/clickhouse-server",
        "",
    );
    assert_eq!(String::from_utf8_lossy(&found.stdout), "");
    let used = cluster.ch1.sh("ls /var/lib/clickhouse/preprocessed_configs");
    assert!(used.contains("config.xml"), "looked in the wrong place: {used}");
}

fn pinned(cluster: &Cluster) {
    let pin = "SELECT value FROM system.settings WHERE name = 'compatibility'";
    assert_eq!((cluster.ask(pin).as_str(), cluster.ask2(pin).as_str()), ("", "26.3"));
    // ... without lifting the limits that both versions have.
    let limits = "SELECT name, value FROM system.settings WHERE name IN ('http_max_fields', 'http_max_field_name_size',
        'http_max_request_header_size', 'http_headers_read_timeout') ORDER BY name";
    assert_eq!(cluster.ask(limits), cluster.ask2(limits));
    // Servers before 26.12 know every name here. The newest ones leave out `parallel_hash`, another name for `hash`.
    let joins = cluster.ask2("SELECT value FROM system.settings WHERE name = 'join_algorithm' AND changed");
    assert!([OLD_JOINS, "direct,hash"].contains(&joins.as_str()), "{joins}");
    // It has to reach what is written to disk, not only queries.
    let format = "SELECT value FROM system.merge_tree_settings WHERE name = 'patch_parts_version'";
    if !cluster.ask("SELECT version()").starts_with("26.3.") {
        assert_eq!((cluster.ask(format).as_str(), cluster.ask2(format).as_str()), ("v2", "v1"));
    }
}

fn pinned_keeper(cluster: &Cluster) {
    let [k1, k2] = &cluster.keepers;
    let pin = keeper_compatibility_pin();
    k1.put(&pin);
    let restart = || docker(["restart", "-t", "30", &k1.name]);
    if cluster.ask("SELECT version()").starts_with("26.3.") {
        // The version that needs others to have the pin does not start with it, as documented.
        restart();
        wait("Keeper to refuse the setting", START, || !k1.is_running());
        k1.copy(&[NodeFile { contents: "<clickhouse/>\n".into(), ..pin }]);
        k1.start();
    } else {
        let old_snapshots = || four_letters(k1, "conf").contains("write_snapshot_version=6");
        wait("Keeper to write old snapshots", Duration::from_secs(60), old_snapshots);
        restart();
    }
    for keeper in [k1, k2] {
        wait("the Keepers to have a leader", START, || {
            keeper.is_running() && four_letters(keeper, "srvr").contains("Mode: ")
        });
    }
}

fn layout_change(cluster: &Cluster) {
    let shards = |server: &Container| {
        server
            .sql("SELECT shard_num, host_name FROM system.clusters WHERE cluster = 'main' ORDER BY ALL FORMAT CSV")
            .unwrap()
    };
    assert_eq!(shards(&cluster.ch1), "1,\"ch1\"\n1,\"ch2\"");
    let grown = servers(&[("ch3", "2")], ["k1".into(), "k2".into()]);
    cluster.ch1.put(&grown.cluster_file());
    wait("the new layout", Duration::from_secs(60), || shards(&cluster.ch1) == "1,\"ch1\"\n1,\"ch2\"\n2,\"ch3\"");
    // Only this cluster: the package's example "default" is gone.
    assert_eq!(cluster.ask("SELECT DISTINCT cluster FROM system.clusters"), "main");
    cluster.ch1.put(&cluster.layout.cluster_file());
    wait("the old layout", Duration::from_secs(60), || shards(&cluster.ch1) == "1,\"ch1\"\n1,\"ch2\"");
    // The secret is in a file of its own and survives.
    assert_eq!(cluster.ask("SELECT count() FROM clusterAllReplicas(main, system.one)"), "2");
}

fn no_complaints(cluster: &Cluster) {
    let errors = "SELECT name, last_error_message FROM system.errors WHERE name IN ('UNKNOWN_ELEMENT_IN_CONFIG', 'CANNOT_LOAD_CONFIG', 'UNKNOWN_SETTING')";
    assert_eq!(cluster.ask(errors), "");
    assert_eq!(cluster.ask2(errors), "");
}

/// The price of users in Keeper, and the choice that avoids it. Both are documented, so both are tested.
fn without_keeper(cluster: &Cluster, version: &str) {
    for keeper in &cluster.keepers {
        docker(["stop", "-t", "5", &keeper.name]);
    }
    assert_eq!(cluster.ask("SELECT count() FROM default.r"), "1000", "a running server carries on");

    docker(["restart", "-t", "150", &cluster.ch1.name]);
    wait("the server to give up without Keeper", START, || {
        assert!(cluster.ch1.sql("SELECT 1").is_err(), "it started without Keeper");
        !cluster.ch1.is_running()
    });

    let network = &cluster._network;
    let settings = NewNodes { sql_objects: SqlObjects::OnEachNode, ..new_nodes() };
    let spec = NodeSpec { settings, ..node(&cluster.layout, version, "ch3", "ch3") };
    let alone = start_server(&format!("s{}-ch3", version.replace('.', "-")), network, &spec, &[]);
    wait_for_server(&alone);
    alone.sql("CREATE USER local IDENTIFIED BY 'local-password'").unwrap();
}

/// The first patches of 26.3 do not know every setting that later ones need. Each version starts with the pin that is
/// made for it, and only the later one with the other's too.
#[test]
#[ignore = "needs Docker"]
fn an_early_patch_of_26_3_starts_with_its_own_pin() {
    let (early, late) = ("26.3.9.8", "26.3.84.3");
    for (version, reader, starts) in [(early, early, true), (early, late, false), (late, early, true)] {
        let name = format!("pin-{}-{}", version.replace('.', "-"), reader.replace('.', "-"));
        let options = ["--network", "none", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"];
        let server = Container::create(&name, &options, &image(version), &[]);
        server.copy(&[compatibility_pin(early.parse().unwrap(), "default", true, reader.parse().unwrap())]);
        server.start();
        if starts {
            wait("the server to answer", START, || {
                assert!(server.is_running(), "{} stopped: {}", server.name, server.log());
                server.succeeds("clickhouse-client -q 'SELECT 1'")
            });
            let pinned = server.sh("clickhouse-client -q \"SELECT getSetting('compatibility')\"");
            assert_eq!(pinned.trim_end(), "26.3", "{version} with the pin for {reader}");
        } else {
            wait("the server to give up", START, || !server.is_running());
            assert!(server.log().contains("http_max_request_header_size"), "{}", server.log());
        }
    }
}

#[test]
#[ignore = "needs Docker"]
fn clickhouse_26_3() {
    check("26.3.84.3");
}

#[test]
#[ignore = "needs Docker"]
fn clickhouse_26_8() {
    check("26.8.74.6");
}

#[test]
#[ignore = "needs Docker"]
fn clickhouse_26_12() {
    check("26.12.5.12");
}
