//! What the tests of keephouse-ops teach the simulator, read from the folder of that crate because it is not public.
//!
//! The modules here stand for those of the crate and hold what these files ask of it: the statements and scripts that
//! the simulator has to know. `...` is any text. When the library asks something else one day, the simulator says that
//! nobody has taught it the statement.

#![allow(dead_code, clippy::unwrap_used)]

#[path = "../../../keephouse-ops/src/testing.rs"]
pub mod testing;
mod tests;

use keephouse_core::exec::Output;
use keephouse_core::sql::Rows;
use keephouse_testkit::{Ask, Builder, SimCluster};
use serde_json::json;
pub use tests::{bucket, roll};

pub mod begin {
    pub use keephouse_ops::begin::{MigrationLock, OperationId};
}

pub mod observe {
    pub const REPLICA_HOSTS: &str = "SELECT path, value FROM system.zookeeper WHERE name = 'host' AND path IN ...";
    pub const OWN_ID_LABEL: &str = "ask the machine for its id";
}

pub mod steps {
    pub const BACKUPS: &str = "SELECT count() AS running FROM system.backups WHERE ...";
    pub const LOCAL_FILES: &str = "SELECT name, path FROM ( SELECT replaceRegexpAll(...";
    pub const MARK_LABEL: &str = "mark the last look";
    pub const LEFT_LABEL: &str = "look at what ClickHouse has left";
    pub const REOPEN_LABEL: &str = "open the ports for clients again";
    pub const OWN_INTERFACE: &str = "SELECT toUInt8(interface) AS interface FROM system.processes ...";
    pub const HOLD_CONNECTION: &str = "SELECT sleep(0.5)";
    pub const PENDING: &str = "SELECT 'async' AS kind, ...";
    pub const READ_ONLY: &str =
        "SELECT concat(database, '.', table) AS name FROM system.replicas WHERE is_readonly ...";
    pub const LOST_INSERTS: &str = "SELECT sum(value) AS n FROM system.events ...";
    pub const FLUSH_ERRORS: &str = "SELECT DISTINCT concat(... FROM system.asynchronous_insert_log ...";
    pub const NOTE_LABEL: &str = "look which operation was here";
    pub const INTERSERVER: &str = "SELECT value FROM system.zookeeper WHERE path IN (SELECT replica_path ...";
    pub const REACH_LABEL: &str = "connect to another replica";
    pub const DATABASE_REPLICAS: &str = "SELECT d.name AS database, c.database_shard_name AS shard, ...";
    pub const PASSED_BY: &str = "SELECT entry, groupArrayIf(on_host, is_open) AS hosts FROM ...";
    pub const RESOLVE_LABEL: &str = "look up a host name";
    pub const HOSTS_LABEL: &str = "look at the list of Keeper nodes";
}

pub mod create {
    pub const CLOCK: &str = "SELECT toUnixTimestamp(now()) AS now";
    pub const DATABASES: &str = "SELECT name, engine FROM system.databases WHERE ... ORDER BY name";
    pub const GONE: &str = "SELECT DISTINCT database, table FROM system.replication_queue ...";
    pub const MAY_READ_COLLECTIONS: &str = "CHECK GRANT SHOW NAMED COLLECTIONS SECRETS ON *";
    pub const PATCHES: &str = "SELECT DISTINCT database, table FROM system.parts ...";
    pub const SPECIAL: &str = "SELECT name FROM system.tables WHERE database = 'system' ...";
}

pub mod flush {
    pub const LOST: &str = super::steps::LOST_INSERTS;
    pub const PASS_ON: &str = "SELECT database, name, toBool(engine = 'Buffer') AS is_buffer, ...";
    pub const WAITING: &str = "SELECT DISTINCT database, table AS name FROM system.distribution_queue ...";
}

pub mod job {
    pub const JOBS: &str = "SELECT id, argMax(status, trust) AS status, ...";
}

pub mod machine {
    pub const DELETE_LABEL: &str = "delete objects of a backup";
}

pub mod missing {
    pub const DETACHED_PARTS: &str = "SELECT DISTINCT database, table FROM system.detached_parts ...";
    pub const STUCK: &str = "SELECT database, table FROM system.distribution_queue ...";
}

pub mod place {
    /// Not a pattern: the simulator compares it.
    pub const OWN_OBJECTS: &str =
        r"^[0-9]{8}T[0-9]{6}Z-(full|incremental)/[A-Za-z0-9._-]+/[0-9]+/(\.backup|\.lock|(data|metadata)/.+)$";

    /// Whether keephouse has made the name.
    pub fn parse_name(name: &str) -> Option<()> {
        let (moment, kind) = name.split_once("Z-")?;
        (moment.len() == 15 && ["full", "incremental"].contains(&kind)).then_some(())
    }
}

pub mod restore {
    pub const BEFORE_LABEL: &str = "look which tables were there before the restore";
    pub const ELSEWHERE: &str = "SELECT DISTINCT a.database AS database, a.table AS table FROM ( ...";
    pub const DETACHED: &str =
        "SELECT database, table, toBool(is_permanently) AS stays FROM system.detached_tables ...";
    pub const REFRESHED: &str = "SELECT database, name FROM system.tables WHERE engine = 'MaterializedView' ...";
}

pub mod store {
    pub const PERMISSION: &str = "s3_allow_server_credentials_in_user_queries";
    pub const NEEDS_PERMISSION: &str = "SELECT count() AS n FROM system.settings WHERE ...";
    pub const ATTEMPTS: &str = "SELECT toUInt32OrZero(splitByChar('/', rest)[1]) AS number, ...";
    pub const CHECK: &str = "WITH head AS (...";
    pub const CONTENTS: &str = "SELECT database, name, toBool(max(is_data)) AS has_data FROM ( ...";
    pub const ENTRIES: &str = "SELECT name, entry FROM (...";
    pub const FOLDERS: &str = "SELECT splitByChar('/', rest)[1] AS name, count() AS objects, ...";
    pub const STRANGE_BASES: &str = "SELECT DISTINCT extract(raw, ...";
    pub const WRITE: &str = "INSERT INTO FUNCTION s3(...";
}

pub mod empty {
    pub const NOTE_LABEL: &str = super::steps::NOTE_LABEL;
}

pub mod keeper {
    pub const SNAPSHOT_LABEL: &str = "look at the Keeper snapshots";
    pub const TAKE_SNAPSHOT_LABEL: &str = "take a Keeper snapshot";
}

pub mod pin {
    pub const PIN_PATH: &str = "/etc/clickhouse-server/users.d/zz-keephouse-compat.xml";
}

pub mod trial {
    pub const LABEL: &str = "start ClickHouse on a copy of the configuration";
    pub const CHECKSUM_LABEL: &str = "look which configuration was tried";
}

pub mod views {
    pub const VIEWS: &str = "SELECT r.database AS database, r.view AS view, ...";
}

/// A cluster that nodes can be added to, removed from and replaced in, and that takes its time.
pub fn cluster(builder: Builder) -> SimCluster {
    let sim = testing::teach(builder.table("app.events", 5));
    let names = |rows: Vec<&str>| Rows {
        columns: vec!["name".into()],
        rows: rows.into_iter().map(|name| vec![json!(name)]).collect(),
    };
    // The names that a server or a replica has had.
    sim.on_sql("SELECT ifNull(q.host, '') AS name FROM system.distributed_ddl_queue AS q ...", move |_, _| {
        Ok(names(vec![]))
    });
    sim.on_sql("SELECT database_replica_name AS name FROM system.clusters ...", move |_, _| Ok(names(vec![])));
    // Lists of servers that somebody else keeps, and rows that wait here for another server.
    sim.on_sql("SELECT DISTINCT cluster FROM system.clusters ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT database, table, data_path, ... FROM system.distribution_queue ...", |ask, _| Ok(queues(ask)));
    sim.on_script("look at the settings of the log", |_, _| {
        let stdout = "level \nfile /var/log/clickhouse-server/clickhouse-server.log\n".into();
        Ok(Output { status: 0, stdout, stderr: String::new(), truncated: false })
    });
    testing::slow_down(&sim);
    without_migrations(&sim);
    sim
}

/// The fact `pending` names the tables with such rows, and `queued` is the folder that they wait in.
fn queues(ask: &Ask) -> Rows {
    let fact = |name: &str| {
        let file = ask.machine().files.get(&format!("/sim/{name}"));
        file.map(|file| String::from_utf8(file.contents.clone()).unwrap()).unwrap_or_default()
    };
    let (pending, path) = (fact("pending"), format!("/var/lib/clickhouse/store/{}/", fact("queued")));
    let tables = pending.lines().filter_map(|line| line.strip_prefix("distributed ")?.split_once('.'));
    Rows {
        columns: ["database", "table", "data_path", "files", "broken"].map(Into::into).into(),
        rows: tables.map(|(db, table)| vec![json!(db), json!(table), json!(path), json!(3), json!(0)]).collect(),
    }
}

/// Nobody has ever run a migration there.
pub fn without_migrations(sim: &SimCluster) {
    let unknown = |ask: &mut Ask| Err(ask.sql_error(60, "Unknown table expression identifier 'keephouse.migrations'"));
    sim.on_sql("SELECT scope, max(seq) AS last, ... FROM keephouse.migrations GROUP BY scope", move |ask, _| {
        unknown(ask)
    });
    // It is asked when a server is down, because that one could have the table.
    sim.on_sql("SELECT count() AS ledgers FROM system.zookeeper WHERE name = 'migrations' ...", |_, _| {
        Ok(Rows { columns: vec!["ledgers".into()], rows: vec![vec![json!(0)]] })
    });
}
