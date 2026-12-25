//! Each fault put into a real server under a real systemd, and a healthy one that must stay quiet.
//!
//! Run them one at a time: `cargo test -p keephouse-doctor node:: -- --ignored --test-threads=1`. The
//! first run builds an image for each version.

#![allow(clippy::unwrap_used, clippy::print_stdout)] // What a run prints shows how the findings read.

pub mod lab;

use std::time::{Duration, Instant};

use futures_util::future::{join, join_all};
use keephouse_core::check::{Finding, Severity};
use keephouse_core::{DataDisk, DiskKind, Node};

use crate::report::Outcome;
use lab::{Lab, Options, VERSIONS, docker_ok, of, report};

/// Run a test on every version at once.
pub async fn each_version(name: &str, options: Options<'_>, test: impl AsyncFn(Lab)) {
    let options = &options;
    let test = &test;
    join_all(VERSIONS.map(|version| async move { test(Lab::start(name, version, options).await).await })).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_healthy_busy_node_gives_nothing() {
    let broker = Broker::start("healthy").await;
    let network = format!("--network={}", broker.network());
    let options = Options { docker: &[&network], ..Options::default() };
    each_version("healthy", options, async |lab| {
        lab.sql(HEALTHY).await;
        lab.sql(&kafka("good", "kafka", &lab)).await;
        broker.send("good", r#"{"x": 1}"#).await;
        lab.until("SELECT count() > 0 FROM k.good_target", "1").await;
        // Mistakes of users are no fault of the node.
        lab.sql_that_fails("SELECT no_such_column FROM app.events").await;
        lab.sql_that_fails("SELECT * FROM app.events ORDER BY s, rand() SETTINGS max_memory_usage = 1000000").await;
        lab.sql_that_fails("SELECT * FROM format(CSV, 'x UInt8', 'a,b')").await;
        lab.sql_that_fails("INSERT INTO app.many SELECT number FROM numbers(200)").await;
        // Nor are words in a query, or a client that goes away while it gets an answer.
        lab.sql_that_fails("SELECT coutn() FROM app.events WHERE s LIKE '%I/O error%' OR s = ', errno: 5, strerror: '")
            .await;
        lab.sql_that_fails("SELECT toUInt8('Input/output error on sda')").await;
        lab.sh(HANGS_UP).await;
        lab.until("SELECT count() FROM system.errors WHERE last_error_message LIKE '%I/O error: Broken pipe%'", "1")
            .await;
        lab.sql("SYSTEM FLUSH LOGS").await;
        lab.sh(BUSY).await;
        let report = lab.report().await;
        lab.sh("kill $(cat /tmp/busy)").await;
        // This one belongs to the computer that runs the containers. Kiri has it on.
        let huge_pages = lab.sh("cat /sys/kernel/mm/transparent_hugepage/enabled").await.contains("[always]");
        let wanted: &[&str] = if huge_pages { &["node/os-settings"] } else { &[] };
        let found: Vec<_> = report.problems.iter().map(|problem| problem.check.as_str()).collect();
        assert_eq!(found, wanted, "{report:#?}");
        assert_eq!(report.unchecked, []);
        let passed = report.checks.iter().filter(|check| check.outcome == Outcome::Passed);
        assert_eq!(passed.count(), report.checks.len() - wanted.len());
        assert!(report.checks.len() > 20);
    })
    .await;
}

const HANGS_UP: &str = "timeout 3 curl -sN '127.0.0.1:8123/?max_block_size=1&buffer_size=1&function_sleep_max_microseconds_per_block=0' \
    -d 'SELECT number, sleepEachRow(0.1), randomString(2000) FROM numbers(200)' >/dev/null || true";

const HEALTHY: &str = "
    CREATE DATABASE app;
    CREATE TABLE app.many (n UInt64) ENGINE = MergeTree PARTITION BY n ORDER BY n;
    CREATE TABLE app.events (n UInt64, s String, day Date) ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY n;
    CREATE TABLE app.copies (n UInt64, s String) ENGINE = ReplicatedMergeTree('/t/{shard}/copies', '{replica}') ORDER BY n;
    INSERT INTO app.events SELECT number, randomPrintableASCII(20), today() - number % 60 FROM numbers(300000);
    INSERT INTO app.copies SELECT number, toString(number) FROM numbers(100000);
    ALTER TABLE app.events UPDATE s = 'x' WHERE n % 7 = 0;
    ALTER TABLE app.copies DELETE WHERE n % 7 = 0;
    -- Detached by hand, and small.
    CREATE TABLE app.aside (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO app.aside VALUES (1);
    ALTER TABLE app.aside DETACH PART 'all_1_1_0';
    CREATE DICTIONARY app.used (n UInt64, s String) PRIMARY KEY n SOURCE(CLICKHOUSE(DB 'app' TABLE 'copies'))
        LAYOUT(HASHED()) LIFETIME(MIN 1 MAX 2);
    CREATE DICTIONARY app.unused (n UInt64, s String) PRIMARY KEY n SOURCE(CLICKHOUSE(DB 'app' TABLE 'copies'))
        LAYOUT(HASHED()) LIFETIME(0);
    SELECT dictGet('app.used', 's', 1) FORMAT Null;
    CREATE FUNCTION twice AS x -> x * 2;
    -- Listing its tables takes seconds, and then fails.
    CREATE DATABASE elsewhere ENGINE = PostgreSQL('192.0.2.1:5432', 'db', 'user', 'password');
    BACKUP DATABASE app TO File('/var/lib/clickhouse/backups/one');
    SYSTEM FLUSH LOGS;
";

/// Exactly one finding has this subject, and its evidence has these words.
#[track_caller]
fn one<'a>(findings: &'a [Finding], subject: &str, severity: Severity, words: &[&str]) -> &'a Finding {
    let about: Vec<_> = findings.iter().filter(|finding| finding.subject == subject).collect();
    let [finding] = about[..] else { panic!("{} findings about {subject}, not 1: {findings:#?}", about.len()) };
    assert_eq!(finding.severity, severity, "{finding:#?}");
    let evidence = finding.evidence.join("\n");
    for word in words {
        assert!(evidence.contains(word), "`{word}` is not in the evidence: {finding:#?}");
    }
    finding
}

fn subjects(findings: &[Finding]) -> Vec<&str> {
    let mut subjects: Vec<_> = findings.iter().map(|finding| finding.subject.as_str()).collect();
    subjects.sort_unstable();
    subjects
}

async fn each_configuration_error_counts_until_it_is_repaired(lab: &Lab) {
    const USERS: &str = "/etc/clickhouse-server/users.d/20-typo.xml";
    const CONFIG: &str = "/etc/clickhouse-server/config.d/20-typo.xml";
    const BROKEN_USERS: &str = "<users><x><password/><networks><ip>10.0.0.300</ip></networks></x></users>";
    let write = async |file: &str, text: &str| {
        lab.sh(&format!("echo '<clickhouse>{text}</clickhouse>' >{file}")).await;
    };
    // It takes the server up to two seconds to see a change, and some more when the machine is busy.
    let until = async |words: &[&str]| {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let found = lab.findings("node/config").await;
            let evidence = found.iter().flat_map(|finding| finding.evidence.clone()).collect::<Vec<_>>().join("\n");
            if found.len() == words.len() && words.iter().all(|word| evidence.contains(word)) {
                return found;
            }
            assert!(Instant::now() < end, "waited for {words:?}, still {found:#?}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    // The server has just begun to write the merged file.
    const MERGED: &str = "/var/lib/clickhouse/preprocessed_configs/config.xml";
    lab.sh(&format!("cp {MERGED} /root/merged; : >{MERGED}")).await;
    assert_eq!(lab.findings("node/config").await, []);
    lab.sh(&format!("cat /root/merged >{MERGED}")).await;
    let policy = |disks: &str| {
        format!(
            "<storage_configuration><disks><a><path>/srv/a/</path></a><b><path>/srv/b/</path></b></disks>\
            <policies><p><volumes><v>{disks}</v></volumes></p></policies></storage_configuration>"
        )
    };
    for (file, text, word) in [
        (USERS, "<profiles><default><no_such>1</no_such></default></profiles>", "no_such"),
        // These errors do not say where they come from.
        (USERS, BROKEN_USERS, "10.0.0.300"),
        (
            USERS,
            "<quotas><default><interval><duration>x</duration></interval></default></quotas>",
            "Not a valid integer",
        ),
        (USERS, "<oops", "20-typo.xml"),
        (CONFIG, "<oops", "20-typo.xml"),
        (CONFIG, "<include_from>/no/such.xml</include_from>", "/no/such.xml"),
        (CONFIG, "<mark_cache_size>many</mark_cache_size>", "the setting mark_cache_size"),
        (CONFIG, &policy("<disk>nodisk</disk>"), "Unknown disk nodisk"),
    ] {
        write(file, text).await;
        assert_eq!(until(&[word]).await[0].severity, Severity::Critical);
        lab.sh(&format!("rm {file}")).await;
        until(&[]).await;
    }

    // The main files themselves, and the other format.
    for (file, text) in [("config.xml", "<oops"), ("users.xml", "<oops"), ("config.d/20-typo.yaml", "a: [1")] {
        let file = format!("/etc/clickhouse-server/{file}");
        lab.sh(&format!("[ ! -e {file} ] || cp {file} /root/kept; echo '{text}' >{file}")).await;
        // Without its main file nothing can be read, and both sets fail in the same words.
        assert_eq!(until(&[&file]).await[0].severity, Severity::Critical);
        lab.sh(&format!("if [ -e /root/kept ]; then cat /root/kept >{file}; rm /root/kept; else rm {file}; fi")).await;
        until(&[]).await;
    }

    // Each set of files counts for itself: neither a good change of the other one nor a second mistake that is
    // repaired makes up for it.
    write(USERS, BROKEN_USERS).await;
    until(&["10.0.0.300"]).await;
    write(CONFIG, "<macros><x>y</x></macros>").await;
    lab.until("SELECT count() FROM system.macros WHERE macro = 'x'", "1").await;
    until(&["10.0.0.300"]).await;
    write(CONFIG, "<mark_cache_size>many</mark_cache_size>").await;
    until(&["10.0.0.300", "the setting mark_cache_size"]).await;
    write(CONFIG, &policy("<disk>a</disk><disk>b</disk>")).await;
    lab.until("SELECT count() FROM system.storage_policies WHERE policy_name = 'p'", "1").await;
    until(&["10.0.0.300"]).await;
    lab.sh(&format!("rm {USERS}")).await;
    until(&[]).await;

    // The next start takes this in, and needs no policy that nobody uses.
    write(CONFIG, &policy("<disk>a</disk>")).await;
    assert_eq!(until(&["shall contain disks of the old"]).await[0].severity, Severity::Warning);
    // With a long pause between two looks at the files, the error is not repeated for as long.
    write(CONFIG, "<config_reload_interval_ms>60000</config_reload_interval_ms>").await;
    lab.restart().await;
    assert_eq!(lab.findings("node/config").await, []);
    write(USERS, "<oops").await;
    until(&["20-typo.xml"]).await;
    tokio::time::sleep(Duration::from_secs(15)).await;
    until(&["20-typo.xml"]).await;
    lab.sh(&format!("rm {USERS} {CONFIG}")).await;
    lab.restart().await;
}

const LOW_LIMITS: &str = "<clickhouse>
    <replicated_merge_tree><parts_to_delay_insert>10</parts_to_delay_insert></replicated_merge_tree>
</clickhouse>";

#[tokio::test]
#[ignore = "needs Docker"]
async fn tables_in_trouble_are_named() {
    let options =
        Options { files: &[("/etc/clickhouse-server/config.d/20-low.xml", LOW_LIMITS)], ..Options::default() };
    each_version("tables", options, async |lab| {
        lab.sql(TROUBLE).await;
        lab.sql(
            &["halfway", "slow", "replicated", "exempt", "inactive"]
                .map(|t| format!("INSERT INTO f.{t} SELECT 1;").repeat(6))
                .concat(),
        )
        .await;
        lab.sql(&"INSERT INTO f.full SELECT 1;".repeat(5)).await;
        lab.sql_that_fails("INSERT INTO f.full SELECT 1").await;
        lab.sql("INSERT INTO f.total SELECT number FROM numbers(6)").await;

        // One part of each lost a file or has a flipped byte.
        lab.sh(BREAK_PARTS).await;
        lab.sql_that_fails("SELECT sum(cityHash64(s)) FROM f.copied").await;
        lab.until("SELECT count() FROM system.detached_parts WHERE reason LIKE 'broken%'", "2").await;
        lab.sql_that_fails("SELECT sum(cityHash64(s)) FROM f.rotten").await;
        lab.until("SELECT uniqExact(table) FROM system.mutations WHERE latest_fail_reason != ''", "2").await;

        // The kernel answers this read as it does one of a bad sector.
        lab.sh("cd /var/lib/clickhouse/user_files; ln -s /proc/self/mem bad").await;
        lab.sql_that_fails("SELECT * FROM file('bad', RawBLOB)").await;

        lab.sql("SYSTEM FLUSH LOGS").await;
        let report = lab.report().await;
        assert_eq!(report.unchecked, []);

        let parts = of(&report, "node/too-many-parts");
        let on = ["f.full on ch1", "f.halfway on ch1", "f.replicated on ch1", "f.slow on ch1", "f.total on ch1"];
        assert_eq!(subjects(&parts), on);
        one(&parts, on[0], Severity::Critical, &["partition all: 5 parts", "fail at 5"]);
        one(&parts, on[1], Severity::Warning, &["6 parts", "slow down at 11 and fail at 100"]);
        one(&parts, on[2], Severity::Warning, &["6 parts", "slow down at 10 and fail at 3000"]);
        one(&parts, on[3], Severity::Critical, &["6 parts", "slow down at 4"]);
        one(&parts, on[4], Severity::Warning, &["6 parts, and inserts fail at 10"]);

        let detached = of(&report, "node/broken-parts");
        assert_eq!(subjects(&detached), ["ch1", "f.copied on ch1", "f.lost on ch1"]);
        one(&detached, "f.lost on ch1", Severity::Critical, &["1 part,", "broken-on-start_all_1_1_0"]);
        one(&detached, "f.copied on ch1", Severity::Warning, &["broken_all_0_0_0"]);
        one(&detached, "ch1", Severity::Warning, &["f.aside: 1 part, 6", "MiB of 1.0 GiB"]);

        let mutations = of(&report, "node/mutations");
        assert_eq!(subjects(&mutations), ["f.alone on ch1", "f.together on ch1"]);
        let alone =
            one(&mutations, "f.alone on ch1", Severity::Warning, &["1 not done", "Cannot parse", "mutation_2.txt"]);
        let kill = alone.fix.as_ref().unwrap().split_once("drop it with ").unwrap().1;
        lab.sql(kill).await;
        assert_eq!(lab.sql("SELECT count() FROM system.mutations WHERE table = 'alone' AND NOT is_done").await, "0");
        // Both show the error of the second. Killing the first would lose a good change.
        let words = ["2 not done", "mutation_2.txt: (UPDATE", "mutation_3.txt: (UPDATE"];
        let together = one(&mutations, "f.together on ch1", Severity::Warning, &words);
        assert!(!together.fix.as_ref().unwrap().contains("KILL"));

        let logs = of(&report, "node/system-logs");
        assert_eq!(logs.len(), 2);
        assert!(logs.iter().all(|f| f.severity == Severity::Warning));
        assert!(logs.iter().any(|f| f.evidence[1].starts_with("system.big_log: ")));
        assert!(logs.iter().any(|f| f.evidence[1].starts_with("system.big_log_0: ")));

        let errors = of(&report, "node/errors");
        assert_eq!(errors.len(), 3, "{errors:#?}");
        assert!(
            errors.iter().any(|f| f.severity == Severity::Critical && f.evidence[0].contains("errno: 5, strerror: I"))
        );
        assert!(errors.iter().any(|f| f.severity == Severity::Critical && f.evidence[0].contains("corrupted data")));
        assert!(
            errors
                .iter()
                .any(|f| f.severity == Severity::Warning && f.evidence[0].starts_with("TOO_MANY_PARTS 1 time since"))
        );

        let more = |n: u32| {
            format!(
                "CREATE TABLE f.more{n} (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = 1;
                INSERT INTO f.more{n} SELECT 1;"
            )
        };
        lab.sql(&(0..30).map(more).collect::<String>()).await;
        let parts = lab.findings("node/too-many-parts").await;
        one(&parts, "ch1", Severity::Critical, &["listed: the worst 20 of 35"]);
    })
    .await;
}

const TROUBLE: &str = "
    CREATE DATABASE f;
    CREATE TABLE f.halfway (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = 11, parts_to_throw_insert = 100;
    CREATE TABLE f.slow AS f.halfway ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = '4', max_delay_to_insert = 1, min_delay_to_insert_ms = 1;
    CREATE TABLE f.full AS f.halfway ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = 100, parts_to_throw_insert = '5';
    CREATE TABLE f.replicated AS f.halfway ENGINE = ReplicatedMergeTree('/t/{shard}/f', '{replica}') ORDER BY n
        SETTINGS replicated_deduplication_window = 0;
    -- Healthy: the parts are large enough, or the limit is for parts that are not active.
    CREATE TABLE f.exempt AS f.halfway ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = 4, max_avg_part_size_for_too_many_parts = 1;
    CREATE TABLE f.inactive AS f.halfway ENGINE = MergeTree ORDER BY n SETTINGS inactive_parts_to_delay_insert = 8, inactive_parts_to_throw_insert = 8;
    CREATE TABLE f.total AS f.halfway ENGINE = MergeTree PARTITION BY n ORDER BY n SETTINGS max_parts_in_total = 10;
    SYSTEM STOP MERGES;

    CREATE TABLE f.lost (n UInt64, s String) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE f.rotten AS f.lost ENGINE = MergeTree ORDER BY n;
    CREATE TABLE f.copied AS f.lost ENGINE = ReplicatedMergeTree('/t/{shard}/copied', '{replica}') ORDER BY n;
    INSERT INTO f.lost SELECT number, randomString(100) FROM numbers(1000);
    INSERT INTO f.rotten SELECT * FROM f.lost;
    INSERT INTO f.copied SELECT * FROM f.lost;
    CREATE TABLE f.aside AS f.lost ENGINE = MergeTree ORDER BY n;
    INSERT INTO f.aside SELECT number, randomString(1000) FROM numbers(65000);
    ALTER TABLE f.aside DETACH PARTITION ALL;

    CREATE TABLE system.big_log AS f.lost ENGINE = MergeTree ORDER BY n;
    CREATE TABLE system.big_log_0 AS f.lost ENGINE = MergeTree ORDER BY n;
    INSERT INTO system.big_log SELECT number, randomString(1000) FROM numbers(65000);
    INSERT INTO system.big_log_0 SELECT number, randomString(1000) FROM numbers(65000);

    CREATE TABLE f.alone (n UInt64, s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE f.together AS f.alone ENGINE = MergeTree ORDER BY s;
    INSERT INTO f.alone SELECT number, 'oops' FROM numbers(10);
    INSERT INTO f.together SELECT number, 'oops' FROM numbers(10);
    SYSTEM STOP MERGES f.together;
    ALTER TABLE f.alone UPDATE n = toUInt64(s) WHERE 1;
    ALTER TABLE f.together UPDATE n = 7 WHERE 1;
    ALTER TABLE f.together UPDATE n = toUInt64(s) WHERE 1;
    SYSTEM START MERGES f.together;
";

const BREAK_PARTS: &str = r#"
part() { clickhouse-client -q "SELECT path FROM system.parts WHERE database = 'f' AND table = '$1' AND active LIMIT 1"; }
rm "$(part lost)/columns.txt"
clickhouse-client -m -q "DETACH TABLE f.lost; ATTACH TABLE f.lost"
for table in rotten copied; do
  printf 'broken' | dd of="$(part $table)/data.bin" bs=1 seek=5000 conv=notrunc status=none
done
"#;

#[tokio::test]
#[ignore = "needs Docker"]
async fn dictionaries_and_kafka_tables_that_fail_are_told_from_idle_ones() {
    let broker = Broker::start("faults").await;
    let network = format!("--network={}", broker.network());
    let options = Options { docker: &[&network], ..Options::default() };
    each_version("workload", options, async |lab| {
        lab.sql(DICTIONARIES).await;
        lab.sql_that_fails("SELECT dictGet('d.never', 's', 1)").await;
        lab.sql_that_fails("SYSTEM RELOAD DICTIONARY d.stale").await;
        for (topic, broker) in [("good", "kafka"), ("bad", "kafka"), ("gone", "localhost")] {
            lab.sql(&kafka(topic, broker, &lab)).await;
        }
        lab.sql(&kafka("view", "kafka", &lab).replace("SELECT x FROM", "SELECT throwIf(x = 1, 'no ones') + x AS x FROM")).await;
        lab.sql("CREATE TABLE k.no_view AS k.good ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'good', kafka_group_name = 'other', kafka_format = 'JSONEachRow'").await;
        broker.send("good", r#"{"x": 1}"#).await;
        broker.send("view", r#"{"x": 1}"#).await;
        broker.send("bad", "oops").await;
        lab.until("SELECT uniqExact(table) FROM system.kafka_consumers WHERE length(exceptions.time) >= 3", "3").await;
        lab.until("SELECT count() > 0 FROM k.good_target", "1").await;

        lab.sql("SYSTEM FLUSH LOGS").await;
        let report = lab.report().await;
        assert_eq!(report.unchecked, []);
        let dictionaries = of(&report, "node/dictionaries");
        assert_eq!(subjects(&dictionaries), ["d.never on ch1", "d.stale on ch1"]);
        one(&dictionaries, "d.never on ch1", Severity::Critical, &["never loaded", "Connection refused"]);
        one(&dictionaries, "d.stale on ch1", Severity::Warning, &["last loaded", "d.source"]);
        assert!(!format!("{dictionaries:?}").contains("hunter2"));
        let kafka = of(&report, "node/kafka");
        assert_eq!(subjects(&kafka), ["k.bad on ch1", "k.gone on ch1", "k.view on ch1"]);
        one(&kafka, "k.bad on ch1", Severity::Critical, &["no progress", "Cannot parse input"]);
        one(&kafka, "k.view on ch1", Severity::Critical, &["no ones"]);
        one(&kafka, "k.gone on ch1", Severity::Warning, &["localhost:9092"]);

        // Repaired, it is quiet at once, although its consumers still show the errors.
        lab.sql("DROP TABLE k.view_view; CREATE MATERIALIZED VIEW k.view_view TO k.view_target AS SELECT x FROM k.view").await;
        lab.until("SELECT count() > 0 FROM k.view_target", "1").await;
        lab.until("SELECT sum(num_commits) > 0 AND max(length(exceptions.time)) >= 3 FROM system.kafka_consumers WHERE table = 'view'", "1").await;
        assert_eq!(subjects(&lab.findings("node/kafka").await), ["k.bad on ch1", "k.gone on ch1"]);
    })
    .await;
}

const DICTIONARIES: &str = "
    CREATE DATABASE d;
    CREATE TABLE d.source (n UInt64, s String) ENGINE = MergeTree ORDER BY n;
    INSERT INTO d.source VALUES (1, 'one');
    CREATE DICTIONARY d.stale (n UInt64, s String) PRIMARY KEY n SOURCE(CLICKHOUSE(DB 'd' TABLE 'source')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('d.stale', 's', 1) FORMAT Null;
    DROP TABLE d.source SETTINGS check_table_dependencies = 0;
    CREATE DICTIONARY d.never (n UInt64, s String) PRIMARY KEY n
        SOURCE(HTTP(URL 'http://user:hunter2@127.0.0.1:1/x?token=hunter2' FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY d.unused (n UInt64, s String) PRIMARY KEY n
        SOURCE(HTTP(URL 'http://127.0.0.1:1/x' FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(0);
";

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_stop_that_loses_rows_is_foretold_only_when_rows_are_at_risk() {
    const SHORT: &str = "<clickhouse><shutdown_wait_unfinished>5</shutdown_wait_unfinished></clickhouse>";
    let options = Options { files: &[("/etc/clickhouse-server/config.d/20-short.xml", SHORT)], ..Options::default() };
    each_version("shutdown", options, async |lab| {
        // The packaged unit and a short wait, but nobody has rows in memory that were called inserted.
        lab.sql("CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n; SYSTEM FLUSH LOGS").await;
        // These write at once, whatever they ask for.
        lab.sql("INSERT INTO t SETTINGS async_insert = 0, wait_for_async_insert = 0 SELECT 1").await;
        lab.sql("CREATE SETTINGS PROFILE patient SETTINGS wait_for_async_insert = 0, async_insert = 0; SYSTEM FLUSH LOGS").await;
        assert_eq!(lab.findings("node/shutdown").await, []);
        // Whether this one does depends on the version, and only when it does not is a row at risk.
        let rows = "INSERT INTO t SETTINGS wait_for_async_insert = 0 SELECT number FROM numbers(10); SELECT count() FROM t";
        let at_once = lab.sql(rows).await == "11";
        assert_eq!(at_once, lab.version == "26.3");
        lab.sql("SYSTEM FLUSH ASYNC INSERT QUEUE; SYSTEM FLUSH LOGS").await;
        assert_eq!(lab.findings("node/shutdown").await.is_empty(), at_once);

        lab.sh("curl -sS '127.0.0.1:8123/?async_insert=1&wait_for_async_insert=0' -d 'INSERT INTO t VALUES (2)'").await;
        lab.sql("SYSTEM FLUSH ASYNC INSERT QUEUE; SYSTEM FLUSH LOGS").await;
        one(
            &lab.findings("node/shutdown").await,
            "ch1",
            Severity::Warning,
            &[" with wait_for_async_insert = 0 in the last hour", "shutdown_wait_unfinished is 5 s"],
        );

        lab.sql("CREATE SETTINGS PROFILE hasty SETTINGS wait_for_async_insert = 0").await;
        lab.sql("CREATE TABLE buffered AS t ENGINE = Buffer(default, t, 1, 10, 100, 10000, 1000000, 10000000, 100000000)").await;
        let words = ["Buffer tables: default.buffered", "wait_for_async_insert = 0, set for: hasty", "\nshutdown_wait"];
        one(&lab.findings("node/shutdown").await, "ch1", Severity::Warning, &words);

        // A wait that is long enough makes the same node safe.
        lab.sh("sed -i 's/>5</>60</' /etc/clickhouse-server/config.d/20-short.xml").await;
        lab.restart().await;
        assert_eq!(lab.findings("node/shutdown").await, []);

        let unit = |lines: &str| {
            format!("printf '[Service]\\n{lines}\\n' >/etc/systemd/system/clickhouse-server.service.d/stop.conf; systemctl daemon-reload")
        };
        lab.sh(&unit("TimeoutStopSec=45s")).await;
        lab.restart().await;
        let words = ["systemd kills the server 45 s after", "it may wait 60 s"];
        assert_eq!(one(&lab.findings("node/shutdown").await, "ch1", Severity::Warning, &words).evidence.len(), 3);
        lab.sh(&unit("Environment=CLICKHOUSE_WATCHDOG_NO_FORWARD=0")).await;
        lab.restart().await;
        let words = ["watchdog passes systemd's stop signal on a second time"];
        assert_eq!(one(&lab.findings("node/shutdown").await, "ch1", Severity::Warning, &words).evidence.len(), 3);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_will_not_start_again_or_did_not_is_reported() {
    each_version("starts", Options::default(), async |lab| {
        lab.sql("CREATE DATABASE f; CREATE TABLE f.bad (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS max_suspicious_broken_parts = 0").await;
        lab.sql("INSERT INTO f.bad SELECT 1; CREATE DATABASE g; CREATE TABLE g.good AS f.bad ENGINE = MergeTree ORDER BY n; INSERT INTO g.good SELECT 1").await;

        // A broken file does nothing to a server that runs.
        const FILE: &str = "/etc/clickhouse-server/users.d/20-typo.xml";
        lab.sh(&format!("echo '<clickhouse><profiles><default><no_such>1</no_such></default></profiles></clickhouse>' >{FILE}")).await;
        lab.until("SELECT count() FROM system.errors WHERE name = 'CANNOT_LOAD_CONFIG'", "1").await;
        one(&lab.findings("node/config").await, "ch1", Severity::Critical, &["no_such", "users.xml"]);
        assert_eq!(lab.findings("node/server").await, []);

        // It says so again after the fact.
        lab.sh("systemctl restart --no-block clickhouse-server; sleep 8").await;
        let report = lab.report().await;
        let words = ["is activating", "started it again", "no_such"];
        lab.sh("until [ $(systemctl show clickhouse-server -p NRestarts --value) -gt 0 ]; do sleep 1; done").await;
        assert!(report.unchecked.iter().any(|gap| gap.checks.contains(&"node/config".to_owned())), "{report:?}");
        let report = lab.report().await;
        one(&of(&report, "node/server"), "ch1", Severity::Critical, &words);

        lab.sh(&format!("rm {FILE}; systemctl stop clickhouse-server")).await;
        one(&of(&lab.report().await, "node/server"), "ch1", Severity::Critical, &["is inactive"]);

        // Someone starts it by hand.
        lab.sh("setsid -f runuser -u clickhouse -- clickhouse-server --config /etc/clickhouse-server/config.xml --daemon >/dev/null 2>&1").await;
        lab.up().await;
        let by_hand = lab.findings("node/server").await;
        one(&by_hand, "ch1", Severity::Warning, &["clickhouse-server is inactive", "that systemd did not start"]);
        lab.sh("pkill -x clickhouse-serv; while pgrep -x clickhouse-serv; do sleep 0.2; done").await;
        lab.sh("systemctl start clickhouse-server").await;
        lab.up().await;
        assert_eq!(lab.findings("node/server").await, []);
        assert_eq!(lab.findings("node/config").await, []);

        each_configuration_error_counts_until_it_is_repaired(&lab).await;

        // One table that does not load hides its whole database, and must not hide the others.
        lab.sh("rm \"$(clickhouse-client -q \"SELECT path FROM system.parts WHERE database = 'f' LIMIT 1\")/columns.txt\"").await;
        lab.restart().await;
        let report = lab.report().await;
        one(&of(&report, "node/tables-not-loaded"), "f.bad on ch1", Severity::Critical, &["max_suspicious_broken_parts"]);
        let hidden: Vec<_> = report.unchecked.iter().filter(|gap| gap.reason.ends_with("did not load, and ClickHouse hides the rest of its database: f")).collect();
        assert_eq!(hidden.len(), 1, "{report:?}");
        assert!(hidden[0].checks.contains(&"node/too-many-parts".to_owned()), "{hidden:?}");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn crashes_and_what_they_leave_are_reported() {
    // With this limit ClickHouse outgrows the container, as it would a machine.
    const GREEDY: &str =
        "<clickhouse><max_server_memory_usage_to_ram_ratio>3</max_server_memory_usage_to_ram_ratio></clickhouse>";
    let options = Options {
        files: &[("/etc/clickhouse-server/config.d/20-greedy.xml", GREEDY)],
        docker: &["--privileged"],
        ..Options::default()
    };
    each_version("crash", options, async |lab| {
        one(
            &lab.findings("node/memory-limit").await,
            "ch1",
            Severity::Critical,
            &["max_server_memory_usage_to_ram_ratio is 3"],
        );
        // The kernel's log is that of the whole host, where another container may have run out of memory.
        let before = of(&lab.report().await, "node/crashes");
        assert!(
            before.iter().all(|finding| finding.evidence.len() == 1 && finding.evidence[0].contains("kernel")),
            "{before:?}"
        );

        // The client and clickhouse-local are killed for the memory they take themselves.
        let kernel_says = async |name: &str| {
            let line = format!("$(date +%s).5 ch1 kernel: Out of memory: Killed process 4711 ({name}) total-vm:1kB");
            lab.sh(&format!(
                "cat >/usr/local/bin/journalctl <<'X'
#!/bin/bash
case \"$*\" in *kernel*) echo \"{line}\" ;; *) exec /usr/bin/journalctl \"$@\" ;; esac
X
chmod 755 /usr/local/bin/journalctl"
            ))
            .await;
            lab.findings("node/crashes").await.len()
        };
        assert_eq!((kernel_says("clickhouse-clie").await, kernel_says("clickhouse-loca").await), (0, 0));
        assert_eq!(kernel_says("clickhouse-serv").await, 1);
        lab.sh("rm /usr/local/bin/journalctl").await;

        lab.sh("kill -SEGV $(pgrep -x clickhouse-serv); mkdir -p /var/crash; fallocate -l 1100M /var/crash/core.1")
            .await;
        lab.sh("until systemctl show clickhouse-server -p NRestarts --value | grep -q 1; do sleep 1; done").await;
        lab.up().await;
        lab.until("SELECT count() > 0 FROM system.tables WHERE name = 'crash_log'", "1").await;
        let crashes = lab.findings("node/crashes").await;
        assert_eq!(crashes.len(), 2, "{crashes:#?}");
        assert_eq!(crashes[0].severity, Severity::Critical);
        assert!(crashes[0].evidence[0].starts_with("started again by systemd after it ended by itself: 1 in"));
        assert!(crashes[0].evidence[1].starts_with(&format!("signal 11 in ClickHouse {}.", lab.version)));
        assert_eq!(crashes[1].evidence, ["1.1 GiB in all", "1.1 GiB in /var/crash/core.1"]);
        lab.sh("rm /var/crash/core.1").await;

        // Something else takes all memory, and the kernel picks ClickHouse.
        lab.sh("echo 1000 >/proc/$(pgrep -x clickhouse-serv)/oom_score_adj; tail /dev/zero || true").await;
        lab.sh("until systemctl show clickhouse-server -p NRestarts --value | grep -q 2; do sleep 1; done").await;
        lab.up().await;
        one(
            &lab.findings("node/crashes").await,
            "ch1",
            Severity::Critical,
            &["by itself: 2 in", "killed by the kernel for lack of memory"],
        );
        // A reboot does not make it forget why.
        lab.sh("echo 0b3f1f7e-6a5c-4c43-9d1e-2f1f2f3f4f5f >/tmp/boot; mount --bind /tmp/boot /proc/sys/kernel/random/boot_id").await;
        one(&lab.findings("node/crashes").await, "ch1", Severity::Critical, &["killed by the kernel for lack of memory"]);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn settings_of_the_machine_are_judged_by_what_the_server_runs_with() {
    // The files that ClickHouse and the script read are replaced in this container only.
    const LOGGER: &str = "<clickhouse><logger><rotation>never</rotation></logger></clickhouse>";
    const LIMITS: &str = "[Service]\nLimitNOFILE=5000\n";
    let options = Options {
        files: &[
            ("/etc/clickhouse-server/config.d/20-logger.xml", LOGGER),
            ("/etc/systemd/system/clickhouse-server.service.d/limits.conf", LIMITS),
            ("/fake/huge", "[always] madvise never\n"),
            ("/fake/huge-on-request", "always [madvise] never\n"),
            ("/fake/overcommit", "2\n"),
            ("/fake/clock", "xen\n"),
            ("/fake/maps", "300\n"),
        ],
        docker: &["--privileged"],
        ..Options::default()
    };
    each_version("machine", options, async |lab| {
        // The machine under the containers may have them always on.
        lab.sh("mount --bind /fake/huge-on-request /sys/kernel/mm/transparent_hugepage/enabled").await;
        let before = lab.findings("node/os-settings").await;
        assert_eq!(before.len(), 1, "{before:#?}");
        assert_eq!(before[0].evidence, ["limit of the running server: 5000"]);

        lab.sh(
            "mount --bind /fake/huge /sys/kernel/mm/transparent_hugepage/enabled
            mount --bind /fake/clock /sys/devices/system/clocksource/clocksource0/current_clocksource
            mount --bind /fake/overcommit /proc/sys/vm/overcommit_memory
            mount --bind /fake/maps /proc/sys/vm/max_map_count",
        )
        .await;
        let evidence: Vec<_> = lab.findings("node/os-settings").await.into_iter().map(|f| f.evidence.concat()).collect();
        let wanted = ["enabled is always", "overcommit_memory is 2", "max_map_count = 300", ": 5000", "clock source: xen"];
        assert!(evidence.len() == 5 && wanted.iter().all(|w| evidence.iter().any(|e| e.contains(w))), "{evidence:?}");

        one(&lab.findings("node/server-log").await, "ch1", Severity::Warning, &["clickhouse-server.log: its size limit is never", "holds"]);
        lab.sh("cd /var/log/clickhouse-server; truncate -s 2G clickhouse-server.log; rm clickhouse-server.log").await;
        let deleted = async || {
            let logs = lab.findings("node/server-log").await;
            logs.iter().filter(|f| f.evidence == ["2.0 GiB in deleted files"]).count()
        };
        assert_eq!(deleted().await, 1);
        // What the message advises.
        lab.sh("systemctl kill --signal=HUP clickhouse-server; clickhouse-client -q 'SELECT 1'; sleep 2").await;
        assert_eq!(deleted().await, 0);
        lab.sh("sed -i 's|<rotation>never</rotation>|<log>/var/log/clickhouse-server/server.%Y%m%d.log</log>|' /etc/clickhouse-server/config.d/20-logger.xml").await;
        lab.restart().await;
        one(&lab.findings("node/server-log").await, "ch1", Severity::Warning, &["server.%Y%m%d.log"]);
        // The way to switch it off before 26.3, and the only one for the error log.
        lab.sh("sed -i 's|<log>.*</log>|<size>never</size>|' /etc/clickhouse-server/config.d/20-logger.xml").await;
        lab.restart().await;
        let words = ["clickhouse-server.log: its size limit is never", "clickhouse-server.err.log: its size limit is never"];
        one(&lab.findings("node/server-log").await, "ch1", Severity::Warning, &words);
        lab.sh("rm /etc/clickhouse-server/config.d/20-logger.xml").await;
        lab.restart().await;
        assert_eq!(lab.findings("node/server-log").await, []);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn disks_that_are_full_or_not_where_they_should_be_are_reported() {
    let data = ["--tmpfs=/var/lib/clickhouse:size=300m,nr_inodes=20000"];
    let options = Options {
        data: Some(&data),
        docker: &["--privileged", "--tmpfs=/var/log/clickhouse-server:size=100m,mode=777"],
        ..Options::default()
    };
    each_version("disks", options, async |lab| {
        const UNIT: &str = "/etc/systemd/system/clickhouse-server.service.d/data-disk.conf";
        assert_eq!(of(&lab.report().await, "node/data-disk"), []);

        // Nothing makes the server wait for its disk.
        lab.sh(&format!("mv {UNIT} /root/; systemctl daemon-reload")).await;
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Warning, &["nothing tells systemd", "is on tmpfs"]);
        lab.sh("echo 'LABEL=ch /var/lib/clickhouse xfs defaults,nofail 0 2' >>/etc/fstab").await;
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Warning, &["with `defaults,nofail`"]);
        lab.sh("sed -i s/,nofail// /etc/fstab").await;
        assert_eq!(lab.findings("node/data-disk").await, []);
        lab.sh(&format!("sed -i /clickhouse/d /etc/fstab; mv /root/data-disk.conf {UNIT}; systemctl daemon-reload")).await;

        // Six equal parts, and no room for the sum of them twice.
        lab.sql("CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY tuple(); SYSTEM STOP MERGES t").await;
        lab.sql(&"INSERT INTO t SELECT randomString(1000) FROM numbers(5000);".repeat(6)).await;
        lab.sh("fallocate -l $(($(df -B1 --output=avail /var/lib/clickhouse | tail -n 1) - 50000000)) /var/lib/clickhouse/fill").await;
        let space = lab.findings("node/disk-space").await;
        assert_eq!(subjects(&space), ["default.t on ch1", "disk default on ch1"]);
        one(&space, "disk default on ch1", Severity::Warning, &["MiB free of 300.0 MiB"]);
        one(&space, "default.t on ch1", Severity::Warning, &["partition all: 6 parts", "needs 57."]);
        lab.sh("fallocate -l 40M /var/lib/clickhouse/more").await;
        one(&lab.findings("node/disk-space").await, "disk default on ch1", Severity::Critical, &["MiB free of 300.0 MiB"]);
        lab.sh("rm /var/lib/clickhouse/fill /var/lib/clickhouse/more").await;
        assert_eq!(lab.findings("node/disk-space").await, []);

        assert_eq!(lab.findings("node/os-disk").await, []);
        lab.sh("fallocate -l 95M /var/log/clickhouse-server/old.log; mkdir /var/lib/clickhouse/n; cd /var/lib/clickhouse/n; seq $(($(df --output=iavail . | tail -n 1) - 1000)) | xargs touch").await;
        let os = lab.findings("node/os-disk").await;
        let on = ["the disk of /var/lib/clickhouse on ch1", "the disk of /var/log/clickhouse-server on ch1"];
        assert_eq!(subjects(&os), on);
        one(&os, on[0], Severity::Warning, &["free of 20000"]);
        one(&os, on[1], Severity::Warning, &["MiB free of 100.0 MiB", "/var/log/clickhouse-server holds 9"]);
        lab.sh("rm -r /var/log/clickhouse-server/old.log /var/lib/clickhouse/n").await;

        // Mounted read-only, as older kernels leave a disk after an error.
        lab.sh("mount --bind /var/lib/clickhouse /var/lib/clickhouse; mount -o remount,ro,bind /var/lib/clickhouse").await;
        let words = ["mounted at /var/lib/clickhouse"];
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Critical, &words);
        // The running server may have a file open below the mount for a moment.
        let unmount = "for try in $(seq 50); do ! umount /var/lib/clickhouse || exit 0; sleep 0.2; done; exit 1";
        lab.sh(unmount).await;
        lab.sh("mount -t tmpfs late /var/lib/clickhouse").await;
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Critical, &["is on late", "open files are on another device"]);
        lab.sh(unmount).await;
        assert_eq!(lab.findings("node/data-disk").await, []);

        // On the root disk, first on purpose, then because the disk is not there.
        lab.sh("mkdir -p /srv/ch; chown clickhouse: /srv/ch; echo '<clickhouse><path>/srv/ch/</path></clickhouse>' >/etc/clickhouse-server/config.d/20-path.xml").await;
        lab.restart().await;
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Warning, &["/srv/ch/ is on overlay", "root disk"]);
        lab.sh("echo 'LABEL=ch /srv/ch xfs nofail 0 2' >>/etc/fstab").await;
        one(&lab.findings("node/data-disk").await, "ch1", Severity::Critical, &["/etc/fstab has LABEL=ch for /srv/ch"]);

        // Without its tools, it must not call the disk healthy.
        lab.sh("mv /usr/bin/findmnt /usr/bin/journalctl /root").await;
        let report = lab.report().await;
        let unchecked = |id: &str| report.unchecked.iter().any(|gap| gap.checks.iter().any(|check| check == id));
        assert!(unchecked("node/data-disk") && unchecked("node/crashes"), "{report:?}");
    })
    .await;
}

/// The data is on a disk of its own, away from the usual directory, which exists on the root disk, and a second
/// disk is for old data.
#[tokio::test]
#[ignore = "needs Docker"]
async fn every_disk_of_clickhouse_is_judged_wherever_it_is() {
    const DROP_IN: &str = "/etc/systemd/system/clickhouse-server.service.d/data-disk.conf";
    const PATHS: &str = "<clickhouse><path>/data/clickhouse/</path><storage_configuration>
        <disks><cold><path>/mnt/cold/</path></cold><other><path>/srv/other/</path></other></disks>
        <policies><two><volumes><hot><disk>default</disk></hot><cold><disk>cold</disk></cold></volumes></two></policies>
        </storage_configuration></clickhouse>";
    let mount = |place: &str, errors: &str| {
        format!("[Mount]\nWhat=/disks/{errors}.img\nWhere={place}\nType=ext4\nOptions=loop,errors={errors}\n")
    };
    let options = Options {
        docker: &["--privileged"],
        files: &[
            ("/fake/paths.xml", PATHS),
            ("/etc/systemd/system/data.mount", &mount("/data", "remount-ro")),
            ("/etc/systemd/system/mnt-cold.mount", &mount("/mnt/cold", "continue")),
        ],
        ..Options::default()
    };
    each_version("places", options, async |lab| {
        let volume = DataDisk { id: "vol-0123".into(), kind: DiskKind::Network, dies_with_node: false, created_at: None, from_snapshot: None };
        let node = Node { data_disks: Some(vec![volume]), ..lab.node() };
        let look = async || report(vec![node.clone()], "default").await;
        let waits = async |lines: &str| {
            lab.sh(&format!("printf '[Unit]\\n{lines}\\n' >{DROP_IN}; systemctl daemon-reload")).await;
        };
        lab.sh(
            "systemctl stop clickhouse-server; umount /var/lib/clickhouse; chown clickhouse: /var/lib/clickhouse
            mkdir /disks; truncate -s 600M /disks/remount-ro.img; truncate -s 100M /disks/continue.img
            mkfs.ext4 -q -N 20000 /disks/remount-ro.img; mkfs.ext4 -q /disks/continue.img
            systemctl daemon-reload; systemctl start data.mount mnt-cold.mount
            install -d -o clickhouse -g clickhouse /data/clickhouse /mnt/cold /srv/other
            mv /fake/paths.xml /etc/clickhouse-server/config.d/20-paths.xml",
        )
        .await;
        waits("AssertPathIsMountPoint=/data\\nRequiresMountsFor=/mnt/cold/x").await;
        lab.sh("systemctl start clickhouse-server").await;
        lab.up().await;
        lab.sql("SYSTEM FLUSH LOGS").await;
        let healthy = look().await;
        for id in ["node/data-disk", "node/os-disk", "node/disk-space"] {
            assert_eq!(of(&healthy, id), []);
        }
        assert_eq!(healthy.unchecked, []);

        // On 26.3 the server cannot show its settings now, and it must not look like one on the root disk.
        const WRONG: &str = "/etc/clickhouse-server/config.d/30-wrong.xml";
        lab.sh(&format!("echo '<clickhouse><mark_cache_size>many</mark_cache_size></clickhouse>' >{WRONG}")).await;
        lab.until("SELECT count() FROM system.errors WHERE name = 'CANNOT_LOAD_CONFIG'", "1").await;
        assert_eq!(lab.findings("node/data-disk").await, []);
        lab.sh(&format!("rm {WRONG}; systemctl stop clickhouse-server")).await;
        let stopped = look().await;
        assert_eq!(of(&stopped, "node/data-disk"), []);
        assert!(stopped.unchecked.iter().any(|gap| gap.checks.iter().any(|id| id == "node/data-disk")), "{stopped:?}");
        // Nobody knows.
        lab.sh("mv /etc/clickhouse-server/config.xml /root/").await;
        assert_eq!(of(&look().await, "node/data-disk"), []);
        lab.sh("mv /root/config.xml /etc/clickhouse-server/; systemctl start clickhouse-server").await;
        lab.up().await;

        // The second disk is gone, and its directory on the root disk takes the data.
        lab.sh("umount /mnt/cold; echo 'LABEL=cold /mnt/cold ext4 defaults,nofail 0 2' >>/etc/fstab").await;
        let words = ["/mnt/cold/ is on overlay", "/etc/fstab has LABEL=cold for /mnt/cold"];
        one(&of(&look().await, "node/data-disk"), "ch1", Severity::Critical, &words);
        lab.sh("sed -i /cold/d /etc/fstab; systemctl start mnt-cold.mount").await;
        assert_eq!(of(&look().await, "node/data-disk"), []);
        waits("AssertPathIsMountPoint=/data").await;
        let words = ["/mnt/cold/ is on /dev/loop", "nothing tells systemd"];
        one(&of(&look().await, "node/data-disk"), "ch1", Severity::Warning, &words);

        // systemd does not follow the link, so it would wait for nothing. Its check for a mount point does.
        lab.sh("ln -s /data /srv/link; sed -i s,/data/clickhouse/,/srv/link/clickhouse/, /etc/clickhouse-server/config.d/20-paths.xml").await;
        lab.restart().await;
        waits("RequiresMountsFor=/mnt/cold /srv/link/clickhouse").await;
        one(&of(&look().await, "node/data-disk"), "ch1", Severity::Warning, &["/srv/link/clickhouse/ is on /dev/loop"]);
        waits("RequiresMountsFor=/mnt/cold /data/clickhouse").await;
        assert_eq!(of(&look().await, "node/data-disk"), []);
        let service = "[Service]\\nExecStartPre=/usr/bin/mountpoint -q /srv/link";
        for line in ["AssertPathIsMountPoint=/srv/link", service] {
            waits(&format!("RequiresMountsFor=/mnt/cold\\n{line}")).await;
            assert_eq!(of(&look().await, "node/data-disk"), [], "{line}");
        }

        // Room for bytes, and none for files.
        lab.sql("CREATE TABLE q (n UInt64) ENGINE = MergeTree ORDER BY n").await;
        // The server takes and frees some meanwhile, so it is a try at one more than there are.
        lab.sh("mkdir /data/n; cd /data/n; seq $(($(df --output=iavail . | tail -n 1) + 1)) | xargs touch || true").await;
        let full = look().await;
        let on = "the disk of /srv/link/clickhouse/ on ch1";
        assert_eq!(subjects(&of(&full, "node/os-disk")), [on]);
        one(&of(&full, "node/os-disk"), on, Severity::Critical, &["free of 20"]);
        // ClickHouse counts the error only when the directory of the part could still be made.
        let counted = "SELECT count() FROM system.errors WHERE last_error_message LIKE '%errno: 28, %'";
        for file in 1.. {
            assert!(file < 100, "no insert ran out of inodes half way");
            lab.sh(&format!("rm /data/n/{file}; clickhouse-client -q 'INSERT INTO q SELECT 1' || true")).await;
            if lab.sql(counted).await != "0" {
                break;
            }
        }
        one(&lab.findings("node/errors").await, "ch1", Severity::Critical, &["errno: 28, strerror: No space left"]);
        lab.sh("rm -r /data/n").await;

        // An error of the file system, on each of these two disks only. With `continue` it goes on working.
        let fail = async |place: &str| {
            lab.sh(&format!("echo 1 >/sys/fs/ext4/$(basename $(findmnt -no SOURCE {place}))/trigger_fs_error")).await;
        };
        fail("/mnt/cold").await;
        one(&of(&look().await, "node/data-disk"), "ch1", Severity::Warning, &["/mnt/cold/", "ext4 has recorded 1 error"]);
        fail("/data").await;
        lab.sql_that_fails("INSERT INTO q SELECT 1").await;
        let mut broken = of(&look().await, "node/data-disk");
        broken.retain(|finding| finding.severity == Severity::Critical);
        one(&broken, "ch1", Severity::Critical, &["/srv/link/clickhouse/", "ext4 has recorded 1 error"]);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_user_without_rights_is_told_so() {
    each_version("weak", Options::default(), async |lab| {
        lab.sql("CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_delay_insert = 2; SYSTEM STOP MERGES t").await;
        lab.sql(&"INSERT INTO t SELECT 1;".repeat(4)).await;
        // A server has no query log in its first seconds.
        lab.sql("CREATE USER weak; GRANT SELECT ON system.* TO weak; SYSTEM FLUSH LOGS").await;
        let unknown = async |checks: &[&str], how: &str| {
            let report = report(vec![lab.node()], "weak").await;
            for id in checks {
                let outcome = report.checks.iter().find(|check| check.id == *id).unwrap().outcome;
                assert_eq!(outcome, Outcome::Unknown, "{id}");
                let told = report.unchecked.iter().any(|gap| gap.checks.iter().any(|c| c == id) && gap.reason.contains(how));
                assert!(told, "{id}: {:?}", report.unchecked);
            }
            report
        };
        let lists = ["too-many-parts", "broken-parts", "mutations", "system-logs", "kafka", "backups", "dictionaries"];
        unknown(&lists.map(|name| format!("node/{name}")).each_ref().map(|s| s.as_str()), "GRANT SHOW ON *.*").await;
        // 26.12 then gives an empty definition for each table, which looks like one without any settings.
        lab.sql("GRANT SHOW TABLES ON *.* TO weak").await;
        let report = report(vec![lab.node()], "weak").await;
        let told = report.unchecked.iter().find(|gap| gap.reason.contains("GRANT SHOW ON *.*")).map(|gap| &gap.checks);
        let lists = ["node/too-many-parts", "node/system-logs"].map(ToOwned::to_owned);
        assert!(told.is_some_and(|checks| lists.iter().all(|id| checks.contains(id))), "{:?}", report.unchecked);
        // Tables alone are not enough to see dictionaries.
        lab.sql("GRANT SHOW TABLES, SHOW COLUMNS ON *.* TO weak").await;
        let report = unknown(&["node/dictionaries"], "may not see dictionaries").await;
        one(&of(&report, "node/too-many-parts"), "default.t on ch1", Severity::Critical, &["4 parts"]);
        // What the message asks for is enough.
        lab.sql("REVOKE ALL ON *.* FROM weak; GRANT SELECT ON system.* TO weak; GRANT SHOW ON *.* TO weak").await;
        assert_eq!(lab::report(vec![lab.node()], "weak").await.unchecked, []);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn backups_that_are_late_failing_or_missing_are_told_apart() {
    each_version("backups", Options::default(), async |lab| {
        // Nothing to lose yet.
        assert_eq!(lab.findings("node/backups").await, []);
        lab.sql("CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n; INSERT INTO t SELECT 1").await;
        one(&lab.findings("node/backups").await, "shard 1", Severity::Warning, &["no good one in the last 90 days"]);

        lab.sql("BACKUP TABLE t TO File('/var/lib/clickhouse/backups/one'); SYSTEM FLUSH LOGS").await;
        assert_eq!(lab.findings("node/backups").await, []);
        // An upgrade gives the log another name.
        lab.sql("RENAME TABLE system.backup_log TO system.backup_log_0").await;
        assert_eq!(lab.findings("node/backups").await, []);
        lab.sql("RENAME TABLE system.backup_log_0 TO system.backup_log").await;

        let history = async |rows: &[(&str, &str, f64)]| {
            let rows: Vec<_> = rows
                .iter()
                .map(|(id, status, days)| {
                    format!(
                        "SELECT '{id}' AS id, 'File(\\'{id}\\')' AS name, '{status}' AS status, now() - toUInt32({days} * 86400) AS start_time, start_time AS end_time,
                        toDate(start_time) AS event_date, start_time AS event_time, toDateTime64(start_time, 6) AS event_time_microseconds,
                        if(status = 'BACKUP_FAILED', 'bucket is gone', '') AS error"
                    )
                })
                .collect();
            let columns = "id, name, status, start_time, end_time, event_date, event_time, event_time_microseconds, error";
            let rows = rows.join(" UNION ALL ");
            lab.sql(&format!("TRUNCATE TABLE system.backup_log; INSERT INTO system.backup_log ({columns}) SELECT {columns} FROM ({rows})")).await;
            lab.findings("node/backups").await
        };
        let daily = ["a", "b", "c"].map(|id| (id, "BACKUP_CREATED"));
        let daily = |late: f64| [(daily[0].0, daily[0].1, late), (daily[1].0, daily[1].1, late + 1.0), (daily[2].0, daily[2].1, late + 2.0)];
        assert_eq!(history(&daily(1.5)).await, []);
        let late = history(&daily(3.0)).await;
        one(&late, "shard 1", Severity::Warning, &["last good one ended 3 days ago", "every 24 h"]);
        let failing = [daily(3.0).as_slice(), &[("d", "BACKUP_FAILED", 2.0), ("e", "BACKUP_FAILED", 1.0)]].concat();
        one(&history(&failing).await, "shard 1", Severity::Critical, &["2 failed since", "last 24 h ago: bucket is gone"]);
        // It was running when the server went down, and nobody wrote down how it ended.
        let cut = history(&[("a", "CREATING_BACKUP", 0.5), ("r", "RESTORED", 0.1)]).await;
        one(&cut, "shard 1", Severity::Critical, &["no good one", "the server stopped while it ran"]);
        // The part of this server worked, and the backup of the cluster did not.
        let part = history(&[("a", "BACKUP_FAILED", 0.5), ("a-internal-ch1", "BACKUP_CREATED", 0.5)]).await;
        one(&part, "shard 1", Severity::Critical, &["no good one"]);
        assert_eq!(history(&[("a-internal-ch1", "BACKUP_CREATED", 0.5)]).await, []);
        // Twelve databases in turn, every night but the last.
        let ages = (0..36).map(|n| (format!("n{n}"), 1.3 + f64::from(n / 12) + f64::from(n % 12) / 48.0));
        let nights: Vec<_> = ages.collect();
        let nights: Vec<_> = nights.iter().map(|(id, days)| (id.as_str(), "BACKUP_CREATED", *days)).collect();
        assert_eq!(history(&nights).await, []);
        let one_fails = [("big1", "BACKUP_FAILED", 1.2), ("big2", "BACKUP_FAILED", 0.2)];
        let beside = history(&[nights.as_slice(), &one_fails].concat()).await;
        one(&beside, "shard 1", Severity::Warning, &["File('big2') failed 4 h ago: bucket is gone", "2 of the first one"]);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_old_server_is_told_to_upgrade_and_still_looked_at() {
    let lab = Lab::start("old", ("25.8", "clickhouse/clickhouse-server:25.8"), &Options::default()).await;
    lab.sql("SYSTEM FLUSH LOGS").await;
    let report = lab.report().await;
    let version = of(&report, "node/version");
    one(&version, "ch1", Severity::Warning, &["it runs 25.8."]);
    assert!(version[0].fix.as_ref().unwrap().contains("26.8, 26.3"));
    assert_eq!(report.notes.len(), 1);
    // 25.8 has no such setting in its list, and that must not read as "nothing wrong".
    let unchecked: Vec<_> = report.unchecked.iter().flat_map(|gap| &gap.checks).collect();
    assert_eq!(unchecked, ["node/server-log"]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn functions_that_only_some_servers_have_are_named() {
    let options = Options::default();
    let [first, second] = VERSIONS.map(|version| Lab::start("function", version, &options));
    let (first, second) = join(first, second).await;
    let nodes = || {
        let other = Node { name: "ch2".into(), replica: Some("r2".into()), ..second.node() };
        vec![first.node(), other]
    };
    let both = "CREATE FUNCTION same AS x -> x + 1; CREATE FUNCTION differs AS x -> x + ";
    first.sql(&format!("{both} 1; CREATE FUNCTION alone AS x -> x")).await;
    second.sql(&format!("{both} 2")).await;
    let functions = of(&report(nodes(), "default").await, "node/functions");
    assert_eq!(subjects(&functions), ["alone", "differs"]);
    one(&functions, "alone", Severity::Warning, &["on: ch1", "not on: ch2"]);
    one(&functions, "differs", Severity::Warning, &["ch1: CREATE FUNCTION", "ch2: CREATE FUNCTION"]);
}

/// Inserts and merges and mutations in the background. The data disk is in memory, so they stay small.
const BUSY: &str = r#"
nohup bash -c '
while :; do
  clickhouse-client -m -q "INSERT INTO app.events SELECT number, randomPrintableASCII(50), today() FROM numbers(10000);
    INSERT INTO app.copies SELECT number, toString(rand()) FROM numbers(10000);
    ALTER TABLE app.copies UPDATE s = upper(s) WHERE n % 3 = 0; OPTIMIZE TABLE app.events FINAL"
  sleep 0.2
done' >/tmp/busy.log 2>&1 &
echo $! >/tmp/busy
sleep 5
[ ! -s /tmp/busy.log ] || { head -n 5 /tmp/busy.log; exit 1; }
"#;

/// One Kafka broker with a network of its own.
struct Broker(String);

impl Broker {
    async fn start(name: &str) -> Self {
        let unique = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() % 1_000_000;
        let broker = Self(format!("c-doctor-node-kafka-{name}-{unique}"));
        docker_ok(&["network", "create", &broker.network()], "").await;
        let network = format!("--network={}", broker.network());
        let container =
            ["run", "-d", "--name", &broker.0, "--memory=1000m", "--cpus=2", &network, "--network-alias=kafka"];
        let command = "redpandadata/redpanda:latest redpanda start --mode dev-container --smp 1 --memory 512M \
                       --overprovisioned --kafka-addr PLAINTEXT://0.0.0.0:9092 --advertise-kafka-addr PLAINTEXT://kafka:9092";
        let command: Vec<_> = command.split_whitespace().collect();
        docker_ok(&[container.as_slice(), command.as_slice()].concat(), "").await;
        broker
            .sh("until rpk cluster info >/dev/null 2>&1; do sleep 0.5; done; rpk topic create good bad view -p 2")
            .await;
        broker
    }

    fn network(&self) -> String {
        format!("{}-net", self.0)
    }

    async fn sh(&self, script: &str) {
        docker_ok(&["exec", "-i", &self.0, "bash", "-eu", "-s"], script).await;
    }

    async fn send(&self, topic: &str, message: &str) {
        docker_ok(&["exec", "-i", &self.0, "rpk", "topic", "produce", topic], &format!("{message}\n")).await;
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let docker = |args: &[&str]| drop(std::process::Command::new("docker").args(args).output());
        docker(&["rm", "-f", "-v", &self.0]);
        docker(&["network", "rm", &self.network()]);
    }
}

fn kafka(topic: &str, broker: &str, lab: &Lab) -> String {
    KAFKA.replace("TOPIC", topic).replace("BROKER", broker).replace("GROUP", lab.version)
}

/// More consumers than partitions, so that one is idle.
const KAFKA: &str = "
    CREATE DATABASE IF NOT EXISTS k;
    CREATE TABLE k.TOPIC (x UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'BROKER:9092', kafka_topic_list = 'TOPIC',
        kafka_group_name = 'TOPIC-GROUP', kafka_format = 'JSONEachRow', kafka_num_consumers = 3, kafka_max_block_size = 1000;
    CREATE TABLE k.TOPIC_target (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW k.TOPIC_view TO k.TOPIC_target AS SELECT x FROM k.TOPIC;
";
