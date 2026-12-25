//! The lock, with servers in memory and a clock that can be turned forward.
#![allow(clippy::unwrap_used)]

use std::collections::VecDeque;

use async_trait::async_trait;
use keephouse_testkit::SimCluster;

use super::*;
use crate::cluster::Target;

const TTL: Duration = Duration::from_secs(60);

fn rows(columns: &[&str], rows: Vec<Vec<Value>>) -> Rows {
    Rows { columns: columns.iter().map(ToString::to_string).collect(), rows }
}

/// One server that keeps the ledger as ClickHouse does: a second insert with the same token is dropped. It refuses to make
/// the table `refused`, and no other statement reaches it.
pub(crate) struct Server {
    /// With the time, in milliseconds since 1970.
    pub rows: std::sync::Mutex<Vec<(i64, Value)>>,
    start: Instant,
    /// What becomes of the next beats: `true` stores the row and never answers.
    hangs: std::sync::Mutex<VecDeque<bool>>,
    /// For how long the program is stopped while it sends the next beat, which never arrives.
    stops: std::sync::Mutex<Option<Duration>>,
    /// The lock of node operations.
    nodes: std::sync::Mutex<Option<(String, i64)>>,
}

impl Server {
    fn now(&self) -> i64 {
        1_700_000_000_000 + i64::try_from(self.start.elapsed().as_millis()).unwrap()
    }
}

#[async_trait]
impl Sql for Server {
    async fn query(&self, _: &Node, query: &Query) -> Result<Rows> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let sql = &query.sql;
        if sql.starts_with("SELECT hostName() AS host") {
            let columns = ["host", "port", "database", "engine"];
            return Ok(rows(&columns, vec![vec![json!("a"), json!(9000), json!("shop"), json!("Atomic")]]));
        }
        if sql.starts_with("SELECT value, version FROM system.zookeeper") {
            let lock = self.nodes.lock().unwrap().clone();
            let lock = lock.into_iter().map(|(value, version)| vec![json!(value), json!(version)]);
            return Ok(rows(&["value", "version"], lock.collect()));
        }
        if sql.contains("system.zookeeper") {
            return Ok(rows(&["count()"], vec![vec![json!(1)]]));
        }
        assert!(sql.starts_with("SELECT 'here'"), "{sql}");
        let mut out = vec![vec![json!("here"), json!("a"), json!("26.8.1.1")]];
        let all = self.rows.lock().unwrap().clone();
        let entry = |row: &Value, value: String| vec![json!("entry"), row["run"].clone(), json!(value)];
        if sql.contains("'table', engine") {
            out.push(vec![json!("table"), json!("MergeTree"), json!("")]);
        } else if sql.contains("'last'") {
            for (at, row) in all.iter().filter(|(_, row)| row["event"] != "beat") {
                out.push(entry(row, json!([row["seq"], row["epoch"], at, row["detail"]]).to_string()));
            }
            let seq = all.iter().map(|(_, row)| row["seq"].as_u64().unwrap()).max().unwrap_or(0);
            let at = all.iter().map(|(at, _)| *at).max().unwrap_or(0);
            out.push(vec![json!("last"), json!(""), json!(json!([seq, self.now() - at]).to_string())]);
        } else if let Some(seq) = query.params.get("seq") {
            let seq: u64 = seq.parse().unwrap();
            for (at, row) in all.iter().filter(|(_, row)| row["seq"] == seq) {
                out.push(entry(row, json!([at, row["detail"]]).to_string()));
            }
        }
        Ok(rows(&["kind", "name", "value"], out))
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let Some((_, row)) = query.sql.split_once("FORMAT JSONEachRow ") else {
            let (node, message) = (node.name.clone(), "no".to_owned());
            let refuses = query.sql.contains("refused");
            return Err(if refuses {
                Error::Sql { node, code: Some(1), message }
            } else {
                Error::NotSent { node, message }
            });
        };
        let row: Value = serde_json::from_str(row).unwrap();
        let is_beat = row["event"] == "beat";
        let stopped = if is_beat { self.stops.lock().unwrap().take() } else { None };
        if let Some(time) = stopped {
            tokio::time::advance(time).await;
            return std::future::pending().await;
        }
        let at = self.now();
        {
            let mut rows = self.rows.lock().unwrap();
            if !rows.iter().any(|(_, known)| known["seq"] == row["seq"]) {
                rows.push((at, row));
            }
        }
        let hangs = is_beat && self.hangs.lock().unwrap().pop_front().unwrap_or(false);
        if hangs { std::future::pending().await } else { Ok(()) }
    }
}

pub(crate) async fn server() -> (Arc<Server>, Arc<Cluster>) {
    let (rows, hangs, stops, nodes) = Default::default();
    let server = Arc::new(Server { rows, start: Instant::now(), hangs, stops, nodes });
    let nodes = vec![SimCluster::shape(1, 1).build().node("s1r1")];
    let cluster = Cluster::connect(Target { sql: server.clone(), nodes, cluster: None }, &[]).await.unwrap();
    (server, Arc::new(cluster))
}

/// Two servers that work on several ON CLUSTER statements at a time. The second one takes this long for each.
struct Pair {
    slow: Duration,
    /// When the database and the table were asked for, and whether the second server lost the table.
    database: std::sync::Mutex<Option<Instant>>,
    table: std::sync::Mutex<Option<(Instant, bool)>>,
}

#[async_trait]
impl Sql for Pair {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let (sql, is_second) = (&query.sql, node.name == "s1r2");
        let (name, replica) = if is_second { ("b", 2) } else { ("a", 1) };
        let is_done = |since: Instant| !is_second || since.elapsed() >= self.slow;
        if sql.starts_with("SELECT hostName() AS host") {
            let columns = ["host", "port", "database", "engine"];
            return Ok(rows(&columns, vec![vec![json!(name), json!(9000), json!("shop"), json!("Atomic")]]));
        }
        if sql.contains("system.zookeeper") {
            return Ok(rows(&["count()"], vec![vec![json!(1)]]));
        }
        if sql.starts_with("SELECT host_name") {
            let host = |name: &str, replica: u32| vec![json!(name), json!(9000), json!(1), json!(replica)];
            return Ok(rows(&["host_name", "port", "shard_num", "replica_num"], vec![host("a", 1), host("b", 2)]));
        }
        if sql.starts_with("SELECT shard_num") {
            return Ok(rows(&["shard_num", "replica_num"], vec![vec![json!(1), json!(replica)]]));
        }
        assert!(sql.starts_with("SELECT 'here'"), "{sql}");
        let mut out = vec![vec![json!("here"), json!(name), json!("26.12.1.1")]];
        let (database, table) = (*self.database.lock().unwrap(), *self.table.lock().unwrap());
        if sql.contains("'self'") {
            out.push(vec![json!("self"), json!(""), json!(format!("1/{replica}"))]);
        }
        if sql.contains("'database'") && database.is_some_and(is_done) {
            out.push(vec![json!("database"), json!("keephouse"), json!("")]);
        }
        if sql.contains("'table'") && table.is_some_and(|(since, lost)| is_done(since) && !(lost && is_second)) {
            out.push(vec![json!("table"), json!("ReplicatedMergeTree"), json!("")]);
            out.push(vec![json!("path"), json!("/keephouse/main/migrations"), json!("")]);
        }
        Ok(rows(&["kind", "name", "value"], out))
    }

    async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
        let database = *self.database.lock().unwrap();
        if query.sql.starts_with("CREATE DATABASE") {
            self.database.lock().unwrap().get_or_insert_with(Instant::now);
        } else {
            assert!(query.sql.starts_with("CREATE TABLE"), "{}", query.sql);
            let lost = database.is_none_or(|since| since.elapsed() < self.slow);
            *self.table.lock().unwrap() = Some((Instant::now(), lost));
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn the_table_does_not_overtake_its_database() {
    let sql = Arc::new(Pair { slow: Duration::from_secs(3), database: None.into(), table: None.into() });
    let sim = SimCluster::shape(1, 2).build();
    let nodes = ["s1r1", "s1r2"].map(|name| sim.node(name)).to_vec();
    let target = Target { sql: sql.clone(), nodes, cluster: Some("main".into()) };
    let cluster = Arc::new(Cluster::connect(target, &[]).await.unwrap());
    let start = Instant::now();
    Ledger::new(cluster).create().await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(8), "{:?}", start.elapsed());
}

async fn session(cluster: &Arc<Cluster>, place: &str) -> Session {
    Session::acquire(cluster.clone(), TTL, 10 * TTL, place, None, |_| ()).await.unwrap()
}

async fn works_for(session: &Session, time: Duration) -> Result<()> {
    let work = async {
        tokio::time::sleep(time).await;
        Ok(())
    };
    session.while_held(work).await
}

/// The beat expires together with the program. What became of the lock shows only when it tries again.
#[tokio::test(start_paused = true)]
async fn a_run_that_was_stopped_during_a_beat_tries_again() {
    let node_operation = r#"{"run":"r","operation":"replace-node ch2","place":"ops-1","step":"s","beat":0}"#;
    for begun in [None, Some((node_operation.to_owned(), 1))] {
        let (server, cluster) = server().await;
        let mut run = session(&cluster, "first").await;
        run.passed = Some(NodesLock::read(&cluster).await.unwrap());
        *server.stops.lock().unwrap() = Some(2 * TTL);
        server.nodes.lock().unwrap().clone_from(&begun);
        match (works_for(&run, 4 * TTL).await, begun) {
            (Ok(()), None) => {}
            (Err(Error::Locked(why)), Some(_)) => assert!(why.contains("replace-node ch2"), "{why}"),
            (ended, begun) => panic!("{begun:?}: {ended:?}"),
        }
        assert!(server.stops.lock().unwrap().is_none(), "it was never stopped");
    }
}

/// The work ends while a beat is on its way: its row is there, and nobody has heard so.
#[tokio::test(start_paused = true)]
async fn a_beat_that_nobody_waited_for_is_no_new_sign_of_life() {
    let (server, cluster) = server().await;
    let first = session(&cluster, "first").await;
    server.hangs.lock().unwrap().push_back(true);
    works_for(&first, Duration::from_millis(15_012)).await.unwrap();
    assert_eq!(server.rows.lock().unwrap().len(), 2, "the beat was not on its way");

    let second = tokio::spawn(async move { (session(&cluster, "second").await, Instant::now()) });
    tokio::time::sleep(Duration::from_secs(50)).await;
    // This one has to be seen, or the first one may not count on its lock.
    let certain = Instant::now() + first.prove().await.unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(!second.is_finished(), "somebody took the lock over");
    assert!(first.prove().await.is_ok());
    let (_second, taken) = second.await.unwrap();
    assert!(taken >= certain, "two runs had the lock for {:?}", certain - taken);
    assert!(matches!(first.prove().await, Err(Error::Locked(_))));
}

#[tokio::test(start_paused = true)]
async fn nothing_begins_under_a_lock_that_is_gone() {
    let (_, cluster) = server().await;
    let first = session(&cluster, "first").await;
    tokio::time::sleep(2 * TTL).await;
    let _second = session(&cluster, "second").await;
    let mut began = false;
    let work = async {
        began = true;
        Ok(())
    };
    let ended: Result<()> = first.while_held(work).await;
    assert!(matches!(ended, Err(Error::Locked(_))) && !began, "{ended:?}");
}

/// No other migration has the number then, so the ledger alone does not show that this run was taken for dead.
#[tokio::test(start_paused = true)]
async fn a_run_that_was_silent_looks_at_the_node_operations_again() {
    let (server, cluster) = server().await;
    let holds = |version| Some((r#"{"operation":"restart s1r1","place":"ops-1"}"#.to_owned(), version));
    let silence = TTL * 5 / 6;
    for (passed, now, is_free) in
        [(None, None, true), (holds(1), holds(1), true), (None, holds(1), false), (holds(1), holds(2), false)]
    {
        *server.nodes.lock().unwrap() = passed.clone();
        let mut run = session(&cluster, "first").await;
        run.passed = Some(NodesLock::read(&cluster).await.unwrap());
        (*server.nodes.lock().unwrap()).clone_from(&now);
        // Nobody takes it for dead yet.
        tokio::time::sleep(silence / 2).await;
        run.record(&Record::Beat).await.unwrap();
        tokio::time::sleep(silence).await;
        let went_on = run.record(&Record::Beat).await;
        assert_eq!(went_on.is_ok(), is_free, "{passed:?}, then {now:?}: {went_on:?}");
        assert!(went_on.is_ok() || matches!(went_on, Err(Error::Locked(_))));
        // It has to be possible to give the lock back.
        run.release().await.unwrap();
    }
    // A part of a node operation has nothing to give way to.
    let run = session(&cluster, "repair").await;
    tokio::time::sleep(silence).await;
    assert!(run.record(&Record::Beat).await.is_ok());
}

/// The laptop sleeps while the answer is on its way, and gives a sign of life before that arrives. A node operation has
/// begun by then, and has heard of nobody.
#[tokio::test(start_paused = true)]
async fn an_answer_from_before_a_long_silence_does_not_count() {
    let (server, cluster) = server().await;
    let mut run = session(&cluster, "first").await;
    let looks = AtomicU64::new(0);
    let look = || async {
        let found = NodesLock::read(&cluster).await?;
        if looks.fetch_add(1, Ordering::Relaxed) == 0 {
            tokio::time::advance(10 * TTL).await;
            *server.nodes.lock().unwrap() = Some((r#"{"operation":"restart s1r1","place":"ops-1"}"#.to_owned(), 1));
            tokio::time::sleep(TTL / 6).await;
        }
        Ok(found)
    };
    run.pass(look).await.unwrap();
    assert!(run.passed.unwrap().len() == 1 && looks.load(Ordering::Relaxed) == 2);
}

/// What one server says to someone who asks whether a migration is at work.
#[derive(Clone, Copy, Debug)]
enum Says {
    Fails(i32),
    /// Nothing.
    Hangs,
    /// The lock is held, with a number that rises, after so many seconds.
    Held(u64),
    /// It is held, and the number stays.
    Left,
    /// It was given back. Whether the server has every record, and how many seconds after the beginning the newest was
    /// made that it knows of and has not got.
    Free {
        knows_all: bool,
        waits_for: fn(u64) -> u64,
    },
}

struct Servers {
    says: BTreeMap<String, Says>,
    start: Instant,
    ledgers: u64,
}

#[async_trait]
impl Sql for Servers {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let time = self.start.elapsed().as_secs();
        let fails = |code| Err(Error::Sql { node: node.name.clone(), code, message: "x".into() });
        let says = self.says[&node.name];
        if matches!(says, Says::Hangs) {
            // As the real client, which also tries to cancel the question.
            tokio::time::sleep(query.timeout + Duration::from_secs(10)).await;
            return fails(None);
        }
        if query.sql.contains("system.zookeeper") {
            return Ok(rows(&["ledgers"], vec![vec![json!(self.ledgers)]]));
        }
        if query.sql.contains("system.replicas") {
            let known = match says {
                Says::Free { knows_all, waits_for } => vec![json!(u8::from(knows_all)), json!(waits_for(time))],
                _ => vec![json!(1), json!(0)],
            };
            return Ok(rows(&["knows_all", "on_its_way"], vec![known]));
        }
        assert!(query.sql.starts_with("SELECT scope, max(seq)"));
        let (last, is_held) = match says {
            Says::Fails(code) => return fails(Some(code)),
            Says::Held(late) => {
                tokio::time::sleep(Duration::from_secs(late)).await;
                (100 + time / 4, 1)
            }
            Says::Left => (100, 1),
            _ => (90, 0),
        };
        let detail = json!({ "event": "locked", "format": 1, "place": "ops-1", "ttl_ms": 15_000 }).to_string();
        let columns = ["scope", "last", "is_held", "detail"];
        Ok(rows(&columns, vec![vec![json!("shop"), json!(last), json!(is_held), json!(detail)]]))
    }

    async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
        unreachable!()
    }
}

#[tokio::test(start_paused = true)]
async fn whoever_asks_hears_of_every_run_or_that_nobody_knows() {
    const NEVER: fn(u64) -> u64 = |_| 0;
    const FREE: Says = Says::Free { knows_all: true, waits_for: NEVER };
    use Says::{Fails, Hangs, Held, Left};
    let sim = SimCluster::shape(2, 2).build();
    let nodes = ["s1r1", "s1r2", "s2r1", "s2r2"].map(|name| sim.node(name));
    let ask = async |says: &[Says], ledgers| {
        let says = nodes.iter().map(|n| n.name.clone()).zip(says.iter().copied()).collect();
        let servers = Servers { says, start: Instant::now(), ledgers };
        let answer = at_work(&servers, &nodes).await;
        match answer {
            Ok(Some(who)) => who,
            Ok(None) => "nobody".into(),
            Err(error) => {
                let error = error.to_string();
                assert!(error.contains("s2r2"), "it does not name the servers: {error}");
                "nobody knows".into()
            }
        }
    };
    let run = "ops-1, in the database `shop`";
    let unread = "somebody whose records only servers have that do not answer";
    for (says, ledgers, expected) in [
        ([Held(0); 4], 1, run),
        ([Left; 4], 1, "nobody"),
        ([FREE; 4], 1, "nobody"),
        ([Fails(60); 4], 0, "nobody"),
        // A look takes longer than the lock lasts, and the others still show that it is alive.
        ([Held(0), Held(0), Held(0), Hangs], 1, run),
        ([Held(0), Held(12), Hangs, Hangs], 1, run),
        ([Left, Left, Hangs, Hangs], 1, "nobody"),
        // One that knows everything is enough, because nodes are repaired when others are down.
        ([FREE, Hangs, Hangs, Hangs], 1, "nobody"),
        ([FREE, Fails(497), Hangs, Fails(60)], 1, "nobody"),
        ([Says::Free { knows_all: false, waits_for: NEVER }, Hangs, Hangs, Hangs], 1, "nobody knows"),
        // It waits for a record whose only copy is gone, or somebody goes on making new ones.
        ([Says::Free { knows_all: true, waits_for: |_| 7 }, Hangs, Hangs, Hangs], 1, "nobody"),
        ([Says::Free { knows_all: true, waits_for: |now| 7 + now / 15 }, Hangs, Hangs, Hangs], 1, unread),
        // A new machine has no ledger yet, and neither has a cluster without migrations.
        ([Fails(81), Fails(497), Fails(497), Fails(497)], 1, "nobody knows"),
        ([Fails(60), Hangs, Hangs, Hangs], 1, "nobody knows"),
        ([Fails(60), Hangs, Hangs, Hangs], 0, "nobody"),
        ([Hangs; 4], 1, "nobody knows"),
    ] {
        assert_eq!(ask(&says, ledgers).await, expected, "{says:?} with {ledgers} ledgers");
    }
}
