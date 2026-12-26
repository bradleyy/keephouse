//! `kh migrate` with the program itself and real containers. What the engine does is tested in keephouse-migrate; here
//! it is whether the commands lead to it, and how it gets along with the commands for nodes.

#![allow(clippy::unwrap_used)]

#[path = "common/bench.rs"]
mod bench;
mod common;
#[path = "common/harness.rs"]
mod harness;

use bench::Bench;

const TABLE: &str = "\
CREATE TABLE orders (id UInt64, what String) ENGINE = ReplicatedMergeTree ORDER BY id;
INSERT INTO orders SELECT number, toString(number) FROM numbers(1000);

-- down
DROP TABLE orders SYNC;
";
/// The second step takes longer than the 20 seconds within which a run shows that it is alive. Whoever finds the lock
/// taken waits for such a sign, and a run that ends before it is no reason to give way.
const SLOW: &str = "\
ALTER TABLE orders ADD COLUMN sku String;
INSERT INTO orders (id, what) SELECT 1000 + number, toString(sleepEachRow(1)) FROM numbers(40)
SETTINGS max_block_size = 1, function_sleep_max_microseconds_per_block = 0;
ALTER TABLE orders ADD COLUMN price UInt32;

-- down
ALTER TABLE orders DROP COLUMN price;
ALTER TABLE orders DROP COLUMN sku;
";
const COLUMNS: &str = "SELECT arrayStringConcat(groupArray(name), ',') FROM system.columns WHERE database = 'shop' \
                       AND table = 'orders'";
const SCHEMA: &str = r#"{"format": 1, "tables": [
    {"name": "orders", "engine": "ReplicatedMergeTree", "order_by": ["id"], "columns": [
        {"name": "id", "type": "UInt64"}, {"name": "what", "type": "String"}, {"name": "note", "type": "String"}]}]}"#;

fn write(bench: &Bench, name: &str, text: &str) {
    std::fs::write(bench.folder.path().join("migrations").join(name), text).unwrap();
}

/// All in one, because each cluster takes a minute and up to 3 GB.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migrations_on_a_cluster_whose_nodes_come_and_go() {
    let bench = Bench::start("migrate", "", "database = \"shop\"").await;
    let first = bench.servers().await.remove(0);
    bench.sql(&first, "CREATE DATABASE shop ON CLUSTER '{cluster}'").await;

    // A folder that somebody forgot is no reason to say that all is done.
    bench.ends("migrate apply --yes", 65, "[no-files]").await;
    let said = bench.done("migrate new orders").await;
    assert!(said.contains("Wrote migrations/0001_orders.sql"), "{said}");
    write(&bench, "0001_orders.sql", TABLE);

    assert!(bench.done("migrate status").await.contains("pending"));
    assert!(bench.done("migrate plan").await.contains("create table orders"));
    bench.ends("migrate apply", 65, "--yes").await;
    bench.assert_all("SELECT count() FROM system.tables WHERE database = 'shop'", "0").await;
    bench.done("migrate apply --yes").await;
    bench.assert_all("SELECT count(), uniqExact(id) FROM shop.orders", "1000\t1000").await;
    assert!(bench.done("migrate apply --yes").await.contains("Nothing to do"));
    assert!(bench.done("migrate check").await.contains("The hosts have what the migrations gave them."));

    // The same servers by nothing but their addresses, as in a deployment that has no access to the machines.
    let ports: Vec<_> = bench.cluster.status().await.unwrap().into_iter().filter_map(|node| node.http_port).collect();
    let urls: Vec<_> = ports.iter().map(|port| format!("\"http://127.0.0.1:{port}\"")).collect();
    let config = "clickhouse_cluster = \"main\"\ndatabase = \"shop\"";
    let config = format!("[clusters.a]\nprovider = {{ servers = {{ urls = [{}] }} }}\n{config}\n", urls.join(", "));
    std::fs::write(bench.folder.path().join("addresses.toml"), config).unwrap();
    assert!(bench.done("--config addresses.toml migrate apply --yes").await.contains("Nothing to do"));
    bench.ends("--config addresses.toml migrate check", 0, "The hosts have what the migrations gave them.").await;
    write(
        &bench,
        "0002_seen.sql",
        "ALTER TABLE orders ADD COLUMN seen UInt8;\n-- down\nALTER TABLE orders DROP COLUMN seen;\n",
    );
    bench.done("--config addresses.toml migrate apply --yes").await;
    bench.assert_all(COLUMNS, "id,what,seen").await;
    bench.done("--config addresses.toml migrate down 0002_seen --yes --confirm shop").await;
    bench.assert_all(COLUMNS, "id,what").await;
    std::fs::remove_file(bench.folder.path().join("migrations/0002_seen.sql")).unwrap();
    bench.ends("--config addresses.toml status", 1, "needs the machines").await;

    // Somebody kills it in the middle, and the next run goes on from there. A node operation gives way to one that is
    // alive.
    write(&bench, "0002_sku.sql", SLOW);
    bench.kill_at("migrate apply --yes", "2: insert").await;
    bench.assert_all(COLUMNS, "id,what,sku").await;
    bench.ends("migrate status", 0, "partly").await;
    // It has the lock when it says so, which is a minute after the first one's last sign of life.
    let goes_on = bench.begin("migrate apply --yes", "2: insert").await;
    let restart = bench.kh("restart --yes").await;
    let running = "a schema migration is running: process ";
    assert!(restart.code == 69 && restart.said.contains(running), "exit {}", restart.code);
    assert!(restart.said.contains(", in the database `shop`"));
    assert_eq!(goes_on.end().await, 0);
    bench.assert_all(COLUMNS, "id,what,sku,price").await;
    bench.assert_all("SELECT count(), uniqExact(id) FROM shop.orders", "1040\t1040").await;

    // A server is down, and a migration goes on without it.
    let away = bench.servers().await.pop().unwrap();
    bench.shell(&away, "systemctl stop clickhouse-server").await;
    write(
        &bench,
        "0003_note.sql",
        "ALTER TABLE orders ADD COLUMN note String;\n-- down\nALTER TABLE orders DROP COLUMN note;\n",
    );
    bench.ends("migrate apply --yes", 65, "[host-down]").await;
    bench.done(&format!("migrate apply --yes --leave-behind {}", away.name)).await;
    assert_eq!(bench.sql(&first, COLUMNS).await, "id,what,sku,price,note");
    bench.ends("migrate status", 1, "Could not check:").await;
    bench.shell(&away, "systemctl start clickhouse-server").await;
    let said = bench.done("migrate repair --yes").await;
    assert!(said.contains("Every host has what the migrations gave it."), "{said}");
    bench.done("migrate status").await;
    bench.assert_all(COLUMNS, "id,what,sku,price,note").await;

    // A new machine takes the place of one that died. The other server has to know for both that no migration runs. The
    // new one gets its tables from it, and lacks nothing.
    let name = &first.name;
    bench.kill(&first).await;
    bench.done(&format!("node replace {name} --yes --confirm {name}")).await;
    bench.done("migrate status").await;
    assert!(bench.done("migrate check").await.contains("The hosts have what the migrations gave them."));
    assert!(bench.done("migrate repair --yes").await.contains("Every host has what the migrations gave it."));
    bench.assert_all("SELECT count(), uniqExact(id) FROM shop.orders", "1040\t1040").await;

    // Back, and what is missing is written from a schema.
    bench.ends("migrate down 0002_sku --yes", 65, "shop").await;
    bench.done("migrate down 0002_sku --yes --confirm shop").await;
    bench.assert_all(COLUMNS, "id,what").await;
    for file in ["0002_sku.sql", "0003_note.sql"] {
        std::fs::remove_file(bench.folder.path().join("migrations").join(file)).unwrap();
    }
    std::fs::write(bench.folder.path().join("schema.json"), SCHEMA).unwrap();
    bench.ends("migrate make --schema schema.json --check", 65, "[missing-files]").await;
    let said = bench.done("migrate make add_note --schema schema.json").await;
    assert!(said.contains("migrations/0002_add_note.sql"), "{said}");
    bench.done("migrate make --schema schema.json --check").await;
    bench.done("migrate apply --yes").await;
    bench.assert_all(COLUMNS, "id,what,note").await;

    // A person says what is true.
    write(&bench, "0003_by_hand.sql", "ALTER TABLE orders ADD COLUMN hand String;\n");
    bench.done("migrate settle 0003_by_hand --done").await;
    assert!(bench.done("migrate apply --yes").await.contains("Nothing to do"));
    bench.assert_all(COLUMNS, "id,what,note").await;
    bench.done("doctor").await;
    bench.end().await;
}
