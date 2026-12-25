//! What gets rendered, without a server.

#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::collections::BTreeMap;
use std::process::Command;

use common::{layout, member, new_nodes, server, spec};
use keephouse_bootstrap::{
    Disk, Layout, NodeFile, NodeSpec, ServerSpec, compatibility_pin, keeper_compatibility_pin, secrets_file,
};
use keephouse_core::config::{NewNodes, SqlObjects};

/// The node that uses everything: a server and a Keeper that joins k1 and k2.
fn full() -> NodeSpec {
    let servers = [server("ch1", "1"), server("ch2", "1")];
    let layout = Layout::new("main", &servers, &[member(1, "k1"), member(2, "k2"), member(5, "ch1")]).unwrap();
    NodeSpec { keeper_id: Some(5), settings: NewNodes { metrics: true, ..new_nodes() }, ..spec(layout) }
}

fn by_path(spec: &NodeSpec) -> BTreeMap<&'static str, NodeFile> {
    spec.files().unwrap().into_iter().map(|file| (file.path, file)).collect()
}

fn refusal(spec: &NodeSpec) -> String {
    spec.files().unwrap_err().to_string()
}

fn with_server(change: impl FnOnce(&mut ServerSpec)) -> NodeSpec {
    let mut spec = spec(layout());
    change(spec.server.as_mut().unwrap());
    spec
}

#[test]
fn files_of_each_kind_of_node() {
    let list = |spec: &NodeSpec| -> String {
        spec.files()
            .unwrap()
            .iter()
            .map(|file| format!("{:04o} {:<10} {} secret={}\n", file.mode, file.owner, file.path, file.secret))
            .collect()
    };
    let keeper = NodeSpec { server: None, ..full() };
    insta::assert_snapshot!(format!("server and Keeper\n{}\nKeeper only\n{}", list(&full()), list(&keeper)));
}

#[test]
fn configuration() {
    let files = by_path(&full());
    for (name, path) in [
        ("node.env", "/etc/keephouse/node.env"),
        ("server", "/etc/clickhouse-server/config.d/10-keephouse.xml"),
        ("logs", "/etc/clickhouse-server/config.d/20-keephouse-logs.xml"),
        ("node", "/etc/clickhouse-server/config.d/20-keephouse-node.xml"),
        ("cluster", "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml"),
        ("users", "/etc/clickhouse-server/users.d/10-keephouse.xml"),
        ("keeper", "/etc/clickhouse-keeper/keeper_config.d/10-keephouse.xml"),
        ("members", "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-members.xml"),
        ("data-volume.service", "/etc/systemd/system/keephouse-data-volume.service"),
        ("server.conf", "/etc/systemd/system/clickhouse-server.service.d/10-keephouse.conf"),
        ("keeper.conf", "/etc/systemd/system/clickhouse-keeper.service.d/10-keephouse.conf"),
    ] {
        insta::assert_snapshot!(name, files[path].contents);
    }
    insta::assert_snapshot!("keeper_compatibility", keeper_compatibility_pin().contents);
    let pin = |profile, pins_joins| {
        let version = |text: &str| text.parse().unwrap();
        compatibility_pin(version("26.8.74.6"), profile, pins_joins, version("26.12.5.12")).contents
    };
    insta::assert_snapshot!("compatibility", pin("default", false));
    insta::assert_snapshot!("compatibility_with_joins", pin("tables", true));
}

/// A server does not start with a setting that it does not know.
#[test]
fn the_pin_has_only_what_its_reader_knows() {
    let pin = |reader: &str| {
        let file = compatibility_pin("26.3.9.8".parse().unwrap(), "default", true, reader.parse().unwrap());
        file.contents
    };
    let without = |text: String| {
        let lines = text.lines().filter(|line| !line.contains("header"));
        lines.map(|line| line.to_owned() + "\n").collect::<String>()
    };
    for (reader, knows_them) in
        [("26.3.1.1", false), ("26.3.9.8", false), ("26.3.10.1", true), ("26.3.84.3", true), ("26.4.1.1", true)]
    {
        assert_eq!(pin(reader).contains("<http_max_request_header_size>"), knows_them, "{reader}");
        assert_eq!(pin(reader).contains("<http_headers_read_timeout>"), knows_them, "{reader}");
        assert_eq!(without(pin(reader)), pin("26.3.9.8"), "{reader}: everything else stays");
    }
}

#[test]
fn the_choices_change_only_what_they_name() {
    let path = "/etc/clickhouse-server/config.d/10-keephouse.xml";
    let shared = by_path(&spec(layout()));
    let with = |settings| by_path(&NodeSpec { settings, ..spec(layout()) });
    let own = with(NewNodes { sql_objects: SqlObjects::OnEachNode, ..new_nodes() });
    assert!(shared[path].contents.contains("<replicated>") && !own[path].contents.contains("<replicated>"));
    assert!(!shared[path].contents.contains("<prometheus>"));
    let metrics = with(NewNodes { metrics: true, ..new_nodes() });
    assert!(metrics[path].contents.contains("<prometheus>"));
    for (one, other) in [(&shared, &own), (&shared, &metrics)] {
        let changed: Vec<_> = one.keys().filter(|path| one[*path] != other[*path]).collect();
        assert_eq!(changed, [&path]);
    }
}

#[test]
fn a_keeper_never_starts_with_itself_alone() {
    let alone = Layout::new("main", &[server("ch1", "1")], &[member(5, "ch1")]).unwrap();
    assert!(refusal(&NodeSpec { keeper_id: Some(5), ..spec(alone) }).contains("names only itself"));

    // Not in the list: by id, by host, or because the caller forgot to add it.
    for (id, host) in [(4, "ch1"), (5, "ch2"), (1, "ch1")] {
        let spec = NodeSpec { keeper_id: Some(id), host: host.into(), ..full() };
        assert!(refusal(&spec).contains("missing from its own member list"), "{id} {host}");
    }
    let no_role = NodeSpec { server: None, keeper_id: None, ..full() };
    assert!(refusal(&no_role).contains("neither a server nor a Keeper"));
}

#[test]
fn a_learner_is_written_as_one() {
    let learner = keephouse_core::keeper::Member { votes: false, ..member(2, "k2") };
    let text = Layout::new("main", &[server("ch1", "1")], &[learner, member(1, "k1")]).unwrap().keeper_file().contents;
    let lines: Vec<_> = text.lines().filter(|line| line.contains("<server>")).map(str::trim).collect();
    assert_eq!(
        lines,
        [
            "<server><id>1</id><hostname>k1</hostname><port>9234</port></server>",
            "<server><id>2</id><hostname>k2</hostname><port>9234</port><learner>true</learner></server>",
        ]
    );
}

fn hosts(nodes: &[keephouse_core::Node]) -> Vec<String> {
    let text = Layout::new("main", nodes, &[member(1, "k1")]).unwrap().cluster_file().contents;
    text.lines()
        .filter_map(|line| line.trim().strip_prefix("<replica><host>")?.split('<').next())
        .map(Into::into)
        .collect()
}

#[test]
fn shard_numbers_stay_what_they_are() {
    // Distributed tables spread rows by position, so 10 must not move in between 1 and 2.
    let order = |shards: &[&str]| {
        let mut nodes: Vec<_> = shards.iter().enumerate().map(|(n, shard)| server(&format!("h{n}"), shard)).collect();
        nodes.reverse();
        assert_eq!(hosts(&nodes), (0..shards.len()).map(|n| format!("h{n}")).collect::<Vec<_>>(), "{shards:?}");
    };
    order(&["1", "2", "9", "10", "11"]);
    order(&["shard1", "shard2", "shard9", "shard10", "shard11"]);
    order(&["eu-1-a", "eu-1-b", "eu-2-a", "eu-10-a"]);
    order(&["10", "east", "east1", "west"]);
    // One name of another kind does not renumber the others.
    order(&["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "x"]);
    order(&["01", "1", "02", "2", "18446744073709551615", "18446744073709551616"]);
    // The order in which AWS lists the nodes changes nothing.
    assert_eq!(hosts(&[server("b", "1"), server("a", "1")]), hosts(&[server("a", "1"), server("b", "1")]));
}

#[test]
fn layouts_that_make_no_sense() {
    let keeper = [member(1, "k1")];
    let error = |name: &str, nodes: &[keephouse_core::Node], keepers: &[_]| {
        Layout::new(name, nodes, keepers).unwrap_err().to_string()
    };
    assert!(error("main", &[server("a", "1"), server("a", "2")], &keeper).contains("in two shards"));
    let homeless = keephouse_core::Node { shard: None, ..server("a", "1") };
    assert!(error("main", &[homeless], &keeper).contains("has no shard"));
    // ClickHouse does not start with it.
    assert!(error("main", &[], &keeper).contains("would have no server"));
    let one = [server("a", "1")];
    assert!(error("main", &one, &[]).contains("at least one Keeper"));
    assert!(error("main", &one, &[member(1, "k1"), member(1, "k2")]).contains("listed twice"));
    assert!(error("main", &one, &[member(1, "k1"), member(2, "k1")]).contains("listed twice"));
    // Keeper 26.8 does not start with it.
    assert!(error("main", &one, &[member(i32::MAX as u32 + 1, "k1")]).contains("too large"));
    Layout::new("main", &one, &[member(i32::MAX as u32, "k1")]).unwrap();
    for name in ["", "1st", "-a", "a b", "a>", "a/", "ä"] {
        assert!(error(name, &one, &keeper).contains("cluster name"), "{name:?}");
    }
    for host in ["", "a b", "a</host>", "a&b", "a:1", "a\nb", "$(id)"] {
        assert!(error("main", &[server(host, "1")], &keeper).contains("host name"), "{host:?}");
        assert!(error("main", &one, &[member(1, host)]).contains("Keeper host name"), "{host:?}");
    }
}

/// Names from tags, which anybody who may set tags can choose.
const HOSTILE: [&str; 6] = [
    "'; touch hacked; '",
    "$(touch hacked)`touch hacked`",
    "<replica>x<!--",
    "a&b \"c\" 'd' \\ é",
    "KEEPHOUSE.END",
    "-->]]><!--",
];

#[test]
fn hostile_names_stay_values() {
    for name in HOSTILE {
        let mut spec = with_server(|server| {
            server.shard = name.into();
            server.replica = name.into();
        });
        spec.cluster = keephouse_core::ClusterName::new(name);
        let files = by_path(&spec);

        // A real shell reads back exactly the name.
        let script = format!(
            "{}\nprintf '%s\\n' \"$KEEPHOUSE_CLUSTER\" \"$KEEPHOUSE_SHARD\" \"$KEEPHOUSE_REPLICA\"",
            files["/etc/keephouse/node.env"].contents
        );
        let output = Command::new("bash").args(["-c", &script]).output().unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap(), format!("{name}\n{name}\n{name}\n"));

        // No markup of its own. That ClickHouse reads the name back is tested on real servers.
        let node = &files["/etc/clickhouse-server/config.d/20-keephouse-node.xml"].contents;
        assert_eq!((node.matches("<replica>").count(), node.matches("<!--").count()), (1, 1), "{node}");
        spec.user_data().unwrap();
    }
}

#[test]
fn values_that_cannot_be_written_are_refused() {
    for name in ["", "a/b", "a{b", "a}b", "x{replica}", "r{7}", "a\nb", "a\0b", "a\u{1b}b", " a", "a ", "${HOME}"] {
        assert!(with_server(|server| server.replica = name.into()).files().is_err(), "replica {name:?}");
        assert!(with_server(|server| server.shard = name.into()).files().is_err(), "shard {name:?}");
    }
    for name in ["", "a b", "a'b", "a$b", "a\nb"] {
        let settings = NewNodes { cluster_secret: name.into(), ..new_nodes() };
        assert!(NodeSpec { settings, ..spec(layout()) }.files().is_err(), "secret {name:?}");
        assert!(
            with_server(|server| server.disk = Disk::Existing { id: name.into() }).files().is_err(),
            "disk {name:?}"
        );
        assert!(NodeSpec { host: name.into(), ..spec(layout()) }.files().is_err(), "host {name:?}");
    }
    assert!(refusal(&with_server(|server| server.disk = Disk::Local { count: 0 })).contains("no local disk"));
}

#[test]
fn the_disk_reaches_the_script() {
    let disk = |disk: Disk| -> Vec<String> {
        let files = by_path(&with_server(|server| server.disk = disk));
        let lines = files["/etc/keephouse/node.env"].contents.lines();
        lines.filter(|line| line.contains("DISK")).map(Into::into).collect()
    };
    let expected = |kind: &str, id: &str, count: u8| {
        [format!("KEEPHOUSE_DISK={kind}"), format!("KEEPHOUSE_DISK_ID={id}"), format!("KEEPHOUSE_LOCAL_DISKS={count}")]
    };
    assert_eq!(disk(Disk::New), expected("new", "", 0));
    assert_eq!(disk(Disk::Existing { id: "vol-0abc".into() }), expected("existing", "vol-0abc", 0));
    assert_eq!(disk(Disk::Local { count: 2 }), expected("local", "", 2));
}

#[test]
fn secrets_are_only_in_their_own_file() {
    let file = secrets_file("main", &"inter<server".into(), &"clu&ster".into()).unwrap();
    assert!(file.secret && file.mode == 0o400 && file.owner == "clickhouse:clickhouse", "{file:?}");
    assert!(file.contents.contains("inter&lt;server") && file.contents.contains("clu&amp;ster"));
    let debug = format!("{file:?}");
    assert!(!debug.contains("&lt;server") && !debug.contains("&amp;ster"), "{debug}");

    for file in full().files().unwrap() {
        assert!(!file.secret, "{}", file.path);
        assert!(file.contents.ends_with('\n') && !file.contents.contains("KEEPHOUSE.END\n"), "{}", file.path);
    }
}

/// The packed files, as the script itself unpacks them, and the script around them.
fn unpack(user_data: &str) -> (String, String) {
    let (start, rest) = user_data.split_once(">\"$files\"\n").unwrap();
    let (packed, end) = rest.split_once("KEEPHOUSE.END\n").unwrap();
    let command = &start[start.find("python3").unwrap()..];
    let output = Command::new("bash").args(["-c", &format!("{command}\n{packed}KEEPHOUSE.END\n")]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let around = format!("{start}>\"$files\"\n[packed files]\nKEEPHOUSE.END\n{end}");
    (String::from_utf8(output.stdout).unwrap(), around)
}

#[test]
fn user_data_holds_every_file() {
    let spec = full();
    let (mut script, around) = unpack(&spec.user_data().unwrap());
    for file in spec.files().unwrap() {
        let part = format!("put {} {:o} <<'KEEPHOUSE.END'\n{}KEEPHOUSE.END\n", file.path, file.mode, file.contents);
        assert_eq!(script.matches(&part).count(), 1, "{}", file.path);
        script = script.replace(&part, "");
    }
    insta::assert_snapshot!("unpack", script);
    insta::assert_snapshot!("user-data", around);
}

#[test]
fn user_data_fits() {
    // A server with a Keeper in a large cluster: 20 shards of 3 replicas, with the long names of EC2.
    let name = |n: usize| format!("ip-10-20-{n}-{n}.eu-central-1.compute.internal");
    let servers: Vec<_> = (0..60).map(|n| server(&name(n), &(n / 3 + 1).to_string())).collect();
    let keepers: Vec<_> = (0..5).map(|n| member(n, &name(n as usize))).collect();
    let spec = NodeSpec { host: name(1), keeper_id: Some(1), ..spec(Layout::new("main", &servers, &keepers).unwrap()) };
    assert!(spec.user_data().unwrap().len() < 15_500, "little room is left for longer names");

    // Beyond that the answer is an error, not a script that EC2 cuts or refuses.
    let servers: Vec<_> = (0..4000).map(|n| server(&format!("h{:x}", n * 7919 % 100_003), &n.to_string())).collect();
    let layout = Layout::new("main", &servers, &[member(1, "k1")]).unwrap();
    let error = common::spec(layout).user_data().unwrap_err().to_string();
    assert!(error.contains("EC2 allows 16384"), "{error}");
}
