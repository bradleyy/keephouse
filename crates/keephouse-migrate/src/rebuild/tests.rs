use super::look::Column;
use super::parts::Part;
use super::*;

fn name() -> Name {
    Name { database: Some("shop".into()), name: "t".into() }
}

fn column(name: &str, type_name: &str, kind: &str, expression: &str) -> Column {
    Column { name: name.into(), type_name: type_name.into(), kind: kind.into(), expression: expression.into() }
}

/// A table that can have a rebuild.
fn table() -> Seen {
    Seen {
        uuid: "1".into(),
        engine: "ReplicatedMergeTree".into(),
        engine_full: "ReplicatedMergeTree('/t/{uuid}', '{replica}') ORDER BY id".into(),
        database_engine: "Atomic".into(),
        columns: vec![column("id", "UInt64", "", ""), column("m", "UInt64", "MATERIALIZED", "id * 2")],
        ..Seen::default()
    }
}

fn rules(refusals: &[Refusal]) -> Vec<&str> {
    refusals.iter().map(|refusal| refusal.rule.as_str()).collect()
}

#[test]
fn a_table_that_would_lose_something_is_refused() {
    let plain = Seen { engine: "MergeTree".into(), engine_full: "MergeTree ORDER BY id".into(), ..table() };
    let zero = format!("{} SETTINGS allow_remote_fs_zero_copy_replication = 1", table().engine_full);
    let database = |engine: &str, table: Seen| Seen { database_engine: engine.into(), ..table };
    for (what, hosts, expected) in [
        ("replicas", vec![table(), table()], [].as_slice()),
        ("one host", vec![plain.clone()], &[]),
        ("hosts with rows of their own", vec![plain.clone(), plain.clone()], &["not-replicated"]),
        ("a table without parts", vec![Seen { engine: "Log".into(), ..table() }], &["not-a-mergetree"]),
        ("an old database", vec![database("Ordinary", table())], &["needs-atomic"]),
        ("a replicated one", vec![database("Replicated", table())], &[]),
        ("a replicated one with a table that is not", vec![database("Replicated", plain)], &["needs-atomic"]),
        ("shared files", vec![Seen { engine_full: zero, ..table() }], &["zero-copy"]),
        ("a policy on one host", vec![table(), Seen { policies: true, ..table() }], &["row-policy"]),
    ] {
        assert_eq!(rules(&of_table(&name(), &hosts)), expected, "{what}");
    }
    let inner = Name { name: ".inner_id.61f0c404".into(), ..name() };
    assert_eq!(rules(&of_table(&inner, &[table()])), ["table-of-a-view"]);
}

#[test]
fn every_host_has_to_be_there() {
    let mut hosts = [Host::fake("ch1", 1, 1), Host::fake("ch2", 1, 2)];
    assert_eq!(rules(&of_hosts(&hosts)), [""; 0]);
    hosts[1].direct = false;
    assert_eq!(rules(&of_hosts(&hosts)), ["needs-every-host"]);
    hosts[1].left_behind = true;
    assert_eq!(rules(&of_hosts(&hosts)), ["host-down"]);
}

#[test]
fn a_second_copy_needs_room_on_every_host() {
    let host = |bytes, free| {
        let part =
            Part { name: "all_1_1_0".into(), partition: "all".into(), rows: 1, bytes, masked: false, quiet: false };
        Seen { parts: vec![part], free, ..table() }
    };
    let rule = |hosts: &[Seen], spare| of_room(&name(), hosts, spare).map(|refusal| refusal.rule);
    assert_eq!(rule(&[host(1000, Some(1200)), host(10, Some(1200))], 0), None);
    assert_eq!(rule(&[host(1000, Some(1200)), host(10, Some(1199))], 0).as_deref(), Some("disk-space"));
    // An earlier attempt is dropped first.
    assert_eq!(rule(&[host(1000, Some(200))], 1000), None);
    assert_eq!(rule(&[host(1000, None)], 0), None);
}

#[test]
fn the_new_table_must_be_able_to_hold_the_old_rows() {
    let names = Names::new("0123456789", 1, &name());
    let rule = |hosts: usize, change: &dyn Fn(&mut Seen)| {
        let mut new = table();
        change(&mut new);
        compare(&names, &table(), &vec![new; hosts]).err().map(|problem| problem.rule)
    };
    let engine = |seen: &mut Seen, name: &str, full: &str| {
        seen.engine = name.into();
        seen.engine_full = full.into();
    };
    assert_eq!(rule(2, &|_| {}), None);
    assert_eq!(rule(1, &|new| engine(new, "MergeTree", "MergeTree ORDER BY id")), None);
    let refused = |rule: Option<String>, expected: &str| assert_eq!(rule.as_deref(), Some(expected));
    refused(rule(2, &|new| engine(new, "MergeTree", "MergeTree ORDER BY id")), "not-replicated");
    refused(rule(2, &|new| new.columns.push(column("x", "UInt8", "", ""))), "columns-differ");
    assert_eq!(rule(2, &|new| new.columns.push(column("x", "UInt8", "ALIAS", "id"))), None);
    // The old rows would keep what the old expression gave.
    refused(rule(2, &|new| new.columns[1].expression = "id * 3".into()), "materialized-differs");
    refused(rule(2, &|new| new.columns[0] = column("id", "UInt64", "MATERIALIZED", "7")), "materialized-differs");
    assert_eq!(rule(2, &|new| new.columns[1].type_name = "UInt32".into()), None);
    assert_eq!(rule(2, &|new| new.columns[1] = column("m", "UInt64", "DEFAULT", "id * 3")), None);
    let states = "ReplicatedAggregatingMergeTree ORDER BY id";
    refused(
        rule(2, &|new| {
            engine(new, "ReplicatedAggregatingMergeTree", states);
            new.columns[1] = column("m", "SimpleAggregateFunction(anyLast, UInt64)", "", "");
        }),
        "order-matters",
    );
}

/// While the computer slept, another run may have taken the lock.
#[tokio::test(start_paused = true)]
async fn a_lock_does_not_outlast_a_sleep() {
    let lasts = Duration::from_secs(50);
    let lock = Lock { since: Moment::now(), lasts };
    assert!(lock.is_held());
    assert!(!Lock { since: lock.since.slept(lasts), lasts }.is_held());
    tokio::time::sleep(lasts).await;
    assert!(!lock.is_held());
}
