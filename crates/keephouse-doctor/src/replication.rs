//! Checks across machines: replication, Keeper, schema, access, versions.
//!
//! Every node is asked on its own, never through `remote_servers`, because that may be what is broken.
//! What only takes time after a restart is reported as information, not as a problem. And a cluster in use
//! changes between two answers: a table that is being created exists on some nodes only. So a finding
//! counts when two looks in a row show it, a few seconds apart, and what one look could not see may show in the next.

mod ddl;
mod drift;
mod facts;
mod identity;
mod interserver;
mod keeper;
mod parts;
mod replicas;
mod tables;
mod versions;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use keephouse_core::check::{Check, CheckCx, Finding, Looked, Severity};
use keephouse_core::{Node, Result, Topology};
use tokio::time::Instant;

use crate::Gaps;
use facts::{Look, Shared};

#[must_use]
pub fn checks() -> Vec<Box<dyn Check>> {
    let shared = Arc::<[Shared; 3]>::default();
    let check = |id, about, make| -> Box<dyn Check> { Box::new(Entry { id, about, make, shared: shared.clone() }) };
    vec![
        check("replication/unreplicated-table", "tables whose rows are on one machine only", |l| {
            Box::pin(tables::unreplicated(l))
        }),
        check("replication/readonly-replica", "tables that take no inserts because they lost Keeper", |l| {
            Box::pin(replicas::readonly(l))
        }),
        check("replication/lag", "replicas that are behind", |l| Box::pin(replicas::lag(l))),
        check("replication/stuck-queue", "replication work that keeps failing", |l| Box::pin(replicas::stuck_queue(l))),
        check("replication/parts-nobody-has", "data that no running replica holds", |l| Box::pin(parts::nobody_has(l))),
        check("replication/lost-parts", "data that ClickHouse gave up on", |l| Box::pin(parts::lost(l))),
        check("replication/ghost-replica", "replicas in Keeper without a machine", |l| Box::pin(replicas::ghosts(l))),
        check("replication/different-paths", "copies of a table that do not replicate to each other", |l| {
            Box::pin(replicas::different_paths(l))
        }),
        check("replication/interserver", "servers that cannot copy data from each other", |l| {
            Box::pin(interserver::unreachable(l))
        }),
        check("schema/drift", "tables, views and functions that differ between nodes", |l| Box::pin(drift::schema(l))),
        check("access/drift", "users and grants that differ between nodes, except for passwords", |l| {
            Box::pin(drift::access(l))
        }),
        check("cluster/stuck-ddl", "ON CLUSTER statements that some node did not run", |l| Box::pin(ddl::stuck(l))),
        check("keeper/quorum", "Keeper members that are down, and how many may still fail", |l| {
            Box::pin(keeper::quorum(l))
        }),
        check("keeper/leader", "Keeper has exactly one leader, and the others keep up", |l| {
            Box::pin(keeper::leader(l))
        }),
        check("keeper/config-files", "configuration files that name other Keeper members", |l| {
            Box::pin(keeper::config_files(l))
        }),
        check("keeper/reconfiguration", "Keeper members can be replaced without downtime", |l| {
            Box::pin(keeper::reconfiguration(l))
        }),
        check("cluster/macros", "shard and replica macros that are missing, shared or changed", |l| {
            Box::pin(identity::macros(l))
        }),
        check("cluster/remote-servers", "nodes that see the cluster differently", |l| {
            Box::pin(identity::remote_servers(l))
        }),
        check("cluster/tags", "machine tags that disagree with the servers", |l| Box::pin(identity::tags(l))),
        check("cluster/auto-scaling", "machines an Auto Scaling group may terminate", |l| {
            Box::pin(identity::auto_scaling(l))
        }),
        check("cluster/versions", "nodes on different versions", |l| Box::pin(versions::mixed(l))),
        check("cluster/compatibility-pin", "old servers are protected from new data formats", |l| {
            Box::pin(versions::compatibility_pin(l))
        }),
        check("cluster/clocks", "clocks and time zones that differ", |l| Box::pin(versions::clocks(l))),
    ]
}

const BETWEEN_LOOKS: Duration = Duration::from_secs(5);
/// A look that takes longer has met a server that keeps us waiting. The next one would wait as long, and a check does not
/// have the time for that.
const SLOW: Duration = Duration::from_secs(15);

/// What a check found, and where it could not look.
type Seen = (Vec<Finding>, Gaps);

struct Entry {
    id: &'static str,
    about: &'static str,
    make: for<'a> fn(&'a Look<'a>) -> BoxFuture<'a, Seen>,
    /// For each look.
    shared: Arc<[Shared; 3]>,
}

#[async_trait]
impl Check for Entry {
    fn id(&self) -> &'static str {
        self.id
    }

    fn about(&self) -> &'static str {
        self.about
    }

    async fn run(&self, cx: &CheckCx) -> Result<Looked> {
        let cx = &with_unique_names(cx);
        let [first, second, third] = &*self.shared;
        let started = Instant::now();
        let first = Look::new(cx, first, None);
        let (mut findings, mut gaps) = (self.make)(&first).await;
        if !findings.is_empty() || (!gaps.is_empty() && started.elapsed() < SLOW) {
            gaps.so_far(&findings);
            tokio::time::sleep(BETWEEN_LOOKS).await;
            let before = std::mem::take(&mut findings);
            let unseen = std::mem::take(&mut gaps);
            let second = Look::new(cx, second, Some(&first));
            (findings, gaps) = (self.make)(&second).await;
            // What the first look could not see may have been there all the time, or be over in a moment. A third look tells.
            let is_unclear = !unseen.is_empty() && !findings.iter().all(|finding| is_among(&before, finding));
            gaps.keep_unseen(unseen);
            if is_unclear {
                gaps.so_far(&findings);
                tokio::time::sleep(BETWEEN_LOOKS).await;
                let (after, more) = (self.make)(&Look::new(cx, third, Some(&second))).await;
                let seen = findings.len();
                findings.retain(|finding| is_among(&before, finding) || is_among(&after, finding));
                // One that did not show again is over, or this look could not see it.
                if findings.len() < seen {
                    gaps.add_new(more);
                }
            } else {
                findings.retain(|finding| is_among(&before, finding));
            }
        }
        for finding in &mut findings {
            self.id.clone_into(&mut finding.check);
        }
        Ok(gaps.finish(findings))
    }
}

fn is_among(findings: &[Finding], finding: &Finding) -> bool {
    findings.iter().any(|f| f.subject == finding.subject)
}

/// The checks compare servers by name, and nothing keeps the Name tags of two machines apart.
fn with_unique_names(cx: &CheckCx) -> CheckCx {
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    for node in &cx.topology.nodes {
        *count.entry(&node.name).or_default() += 1;
    }
    let unique = |node: &Node| match count.get(node.name.as_str()) {
        Some(2..) => Node { name: format!("{} ({})", node.name, node.id), ..node.clone() },
        _ => node.clone(),
    };
    let nodes = cx.topology.nodes.iter().map(unique).collect();
    CheckCx {
        topology: Topology { nodes, ..cx.topology.clone() },
        clickhouse_cluster: cx.clickhouse_cluster.clone(),
        sql: cx.sql.clone(),
        exec: cx.exec.clone(),
        keeper: cx.keeper.clone(),
    }
}

/// A finding without its id, which [`Entry`] fills in.
fn finding(
    severity: Severity,
    subject: impl Into<String>,
    message: impl Into<String>,
    evidence: Vec<String>,
    fix: impl Into<String>,
) -> Finding {
    let fix = Some(fix.into());
    Finding { check: String::new(), severity, subject: subject.into(), message: message.into(), evidence, fix }
}

/// A duration as people say it.
fn ago(secs: u64) -> String {
    match secs {
        0..120 => format!("{secs} s"),
        120..7200 => format!("{} min", secs / 60),
        7200..172_800 => format!("{} h", secs / 3600),
        _ => format!("{} days", secs / 86400),
    }
}

/// Whether ClickHouse is still filling the table, to give it its real name afterwards: `CREATE OR REPLACE`,
/// `CREATE ... AS SELECT` and views that refresh do that.
fn is_temporary(table: &str) -> bool {
    table.starts_with("_tmp_replace_") || table.starts_with(".tmp.inner")
}

fn names<'a>(nodes: impl IntoIterator<Item = &'a Node>) -> String {
    nodes.into_iter().map(|node| node.name.as_str()).collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use keephouse_core::check::Severity::{Critical, Info};
    use keephouse_core::sql::{Query, Rows};
    use keephouse_testkit::SimCluster;
    use serde_json::json;

    use super::*;
    use crate::report::{Limits, Report, run};

    /// Reports what the server says: rows of a severity and a subject, or of the reason for a gap and its place.
    fn as_told<'a>(look: &'a Look<'a>) -> BoxFuture<'a, Seen> {
        Box::pin(async {
            let told = look.cx.sql.query(&look.cx.topology.nodes[0], &Query::new("SELECT this look")).await.unwrap();
            let (mut findings, mut gaps) = (vec![], Gaps::default());
            for row in told.rows {
                match [0, 1].map(|n| row[n].as_str().unwrap()) {
                    ["info", subject] => findings.push(finding(Info, subject, "a fault", vec![], "")),
                    ["critical", subject] => findings.push(finding(Critical, subject, "a fault", vec![], "")),
                    ["never ends", _] => std::future::pending().await,
                    ["waits", _] => tokio::time::sleep(Duration::from_secs(20)).await,
                    [reason, place] => gaps.add(place, reason),
                }
            }
            (findings, gaps)
        })
    }

    type Told = &'static [(&'static str, &'static str)];

    /// The report about one check that looks as often as there are `looks`, and not more often.
    async fn report(looks: Vec<Told>) -> Report {
        let sim = SimCluster::shape(1, 2).build();
        let looks = Mutex::new(looks.into_iter());
        sim.on_sql("SELECT this look", move |_, _| {
            let told = looks.lock().unwrap().next().expect("a look too many");
            let rows = told.iter().map(|(what, place)| vec![json!(what), json!(place)]).collect();
            Ok(Rows { columns: vec!["what".into(), "place".into()], rows })
        });
        let shared = Arc::default();
        let entry = Entry { id: "replication/x", about: "", make: as_told, shared };
        run(&sim.check_cx(), &[Box::new(entry)], &Limits::default(), &[]).await
    }

    #[tokio::test(start_paused = true)]
    async fn the_second_look_drops_what_is_over_and_nothing_else() {
        const LOADS: (&str, &str) = ("it is still loading its tables", "s1r1");
        type Case = (&'static [Told], &'static [&'static str], &'static [&'static str]);
        let cases: [Case; 17] = [
            (&[&[("info", "a"), ("info", "b")], &[("info", "b")]], &["b"], &[]),
            // Seen for the first time by a look that could see no more than the one before.
            (&[&[("info", "a")], &[("info", "a"), ("critical", "b")]], &["a"], &[]),
            // The first look could not see everything, so a third one tells what lasts.
            (&[&[("info", "a"), LOADS], &[("info", "a"), ("critical", "b")], &[("critical", "b")]], &["a", "b"], &[]),
            (&[&[("info", "a"), LOADS], &[("info", "a"), ("critical", "b")], &[("critical", "c")]], &["a"], &[]),
            (
                &[&[("info", "a"), LOADS], &[("critical", "b")], &[("critical", "b"), ("no answer", "s1r2")]],
                &["b"],
                &[],
            ),
            (&[&[("info", "a"), LOADS], &[("critical", "b")], &[("no answer", "s1r2")]], &[], &["s1r2"]),
            (&[&[("info", "a"), LOADS], &[("critical", "b"), LOADS], &[]], &[], &["s1r1"]),
            (&[&[("info", "a"), LOADS], &[LOADS]], &[], &["s1r1"]),
            // A look that found nothing, but could not see everything.
            (&[&[LOADS], &[]], &[], &[]),
            (&[&[LOADS], &[LOADS]], &[], &["s1r1"]),
            // There is no time to wait for a server again, unless there is a finding to confirm.
            (&[&[("waits", ""), LOADS]], &[], &["s1r1"]),
            (&[&[("waits", ""), LOADS, ("info", "a")], &[("info", "a")]], &["a"], &[]),
            (&[&[LOADS], &[("critical", "b")], &[("critical", "b")]], &["b"], &[]),
            (&[&[("info", "a"), LOADS], &[("no answer", "s1r2")]], &[], &["s1r2"]),
            // The second look saw nothing at all, so not s1r1 either.
            (&[&[("info", "a"), LOADS], &[("Keeper is away", "")]], &[], &["everything", "s1r1"]),
            (&[&[("info", "a"), LOADS], &[("no answer", "s1r1")]], &[], &["s1r1"]),
            (&[&[("info", "a")], &[("no answer", "s1r1")]], &[], &["s1r1"]),
        ];
        for (looks, found, unseen) in cases {
            let report = report(looks.to_vec()).await;
            let findings = report.problems.iter().flat_map(|problem| &problem.findings);
            let mut subjects: Vec<_> = findings.map(|finding| finding.subject.clone()).collect();
            subjects.sort();
            assert_eq!(subjects, found, "{looks:?}");
            let all = ["everything".to_owned()];
            let places =
                |gap: &crate::report::Unchecked| if gap.places.is_empty() { all.to_vec() } else { gap.places.clone() };
            let mut places: Vec<_> = report.unchecked.iter().flat_map(places).collect();
            places.sort();
            places.dedup();
            assert_eq!(places, unseen, "{looks:?}: {:?}", report.unchecked);
        }
        // Nothing to confirm, so one look is enough.
        let report = report(vec![&[]]).await;
        assert!(report.problems.is_empty() && report.unchecked.is_empty(), "{report:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_look_that_never_ends_leaves_what_the_ones_before_saw() {
        let first: Told = &[("critical", "app.a on s1r1"), ("no answer", "s1r2")];
        let second: Told = &[("critical", "app.b on s1r2"), ("no answer", "s1r1")];
        for (looks, subject, place) in
            [(vec![first], "app.a on s1r1", "s1r2"), (vec![first, second], "app.b on s1r2", "s1r1")]
        {
            let report = report([looks, vec![&[("never ends", "")]]].concat()).await;
            let found = &report.problems[0].findings[0];
            assert_eq!(found.subject, subject);
            assert_eq!(found.evidence, ["seen once: there was no time left to look again"]);
            assert!(report.unchecked.iter().any(|gap| gap.places == [place]), "{:?}", report.unchecked);
        }
    }
}
