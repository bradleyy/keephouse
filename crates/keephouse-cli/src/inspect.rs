//! `kh status` and `kh doctor`: commands that only look.

use std::time::Duration;

use keephouse_core::Result;
use keephouse_core::check::CheckCx;
use keephouse_core::config::ClusterConfig;
use keephouse_doctor::report::{Limits, Listed, Report, known, list, run, select};
use keephouse_doctor::status::{ClusterStatus, read};

use crate::backend::Target;
use crate::reach::Reach;

pub(crate) async fn status(reach: &Reach, target: &Target) -> Result<ClusterStatus> {
    Ok(read(&reach.check_cx(target).await?, &*reach.cloud, &Limits::default()).await)
}

pub(crate) fn checks() -> Vec<Listed> {
    list(&keephouse_doctor::checks(None))
}

/// `reach` waits until the configuration was found to be good.
pub(crate) async fn doctor(
    reach: impl Future<Output = Result<Reach>>,
    target: &Target,
    wanted: &[String],
) -> Result<Report> {
    diagnose(&target.config, wanted, async { reach.await?.check_cx(target).await }).await
}

/// `cx` waits until the configuration was found to be good.
async fn diagnose(
    config: &ClusterConfig,
    wanted: &[String],
    cx: impl Future<Output = Result<CheckCx>>,
) -> Result<Report> {
    let hours = |hours| Duration::from_secs(u64::from(hours) * 3600);
    let all = keephouse_doctor::checks(config.max_backup_age_hours.map(hours));
    known(&all, &config.silence)?;
    let chosen = select(all, wanted)?;
    Ok(run(&cx.await?, &chosen, &Limits::default(), &config.silence).await)
}

#[cfg(test)]
mod tests {
    use keephouse_core::check::{Finding, Severity};
    use keephouse_core::config::Silence;
    use keephouse_core::sql::Rows;
    use keephouse_testkit::SimCluster;
    use serde_json::{Value, json};

    use super::*;
    use crate::config::local;

    fn row(columns: &[(&str, Value)]) -> Rows {
        let (columns, row) = columns.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).unzip();
        Rows { columns, rows: vec![row] }
    }

    /// Look at a server whose last good backup ended three hours ago.
    async fn backups_with(change: impl FnOnce(&mut ClusterConfig)) -> Result<Report> {
        let sim = SimCluster::shape(1, 1).build();
        sim.on_sql("SELECT uptime() ... FROM system.databases", |_, _| {
            Ok(row(&[("uptime_secs", json!(9000)), ("databases", json!([["app", 1]]))]))
        });
        sim.on_sql("SELECT sum(rows) AS rows FROM system.parts ...", |_, _| Ok(row(&[("rows", json!(5))])));
        sim.on_sql("SELECT name FROM system.tables WHERE database = 'system' ...", |_, _| {
            Ok(row(&[("name", json!("backup_log"))]))
        });
        sim.on_sql("SELECT id, any(name) AS name, ...", |_, _| {
            Ok(row(&[
                ("id", json!("a")),
                ("name", json!("Disk('backups', 'a')")),
                ("status", json!("BACKUP_CREATED")),
                ("secs_ago", json!(3 * 3600)),
                ("error", json!("")),
                ("interrupted", json!(false)),
            ]))
        });
        let mut config = local(None).config;
        change(&mut config);
        diagnose(&config, &["node/backups".into()], async { Ok(sim.check_cx()) }).await
    }

    fn accept(check: &str) -> Silence {
        let (check, reason) = (check.into(), "a test".into());
        Silence { check, subject: None, reason, severity: Severity::Warning }
    }

    #[tokio::test]
    async fn the_doctor_follows_the_configuration() {
        let found = |report: &Report| -> Vec<Finding> {
            assert!(report.unchecked.is_empty(), "{report:?}");
            report.problems.iter().flat_map(|problem| problem.findings.clone()).collect()
        };
        assert_eq!(found(&backups_with(|_| {}).await.unwrap()), []);
        assert_eq!(found(&backups_with(|config| config.max_backup_age_hours = Some(4)).await.unwrap()), []);
        let old = found(&backups_with(|config| config.max_backup_age_hours = Some(2)).await.unwrap());
        assert_eq!(old.len(), 1);
        assert!(old[0].evidence.iter().any(|line| line.ends_with("allows 2 h")), "{old:?}");

        let accepted = backups_with(|config| {
            config.max_backup_age_hours = Some(2);
            config.silence = vec![accept("node/backups")];
        });
        let accepted = accepted.await.unwrap();
        assert_eq!((found(&accepted).len(), accepted.silenced.len()), (0, 1));

        // A name that is no check hides nothing, and nobody would notice.
        let error = backups_with(|config| config.silence = vec![accept("node/backup")]).await.unwrap_err().to_string();
        assert!(error.contains("node/backup"), "{error}");
    }
}
