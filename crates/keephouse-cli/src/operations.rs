//! The backend of the `kh` program.

use async_trait::async_trait;
use keephouse_core::Result;
use keephouse_core::event::Silent;
use keephouse_core::plan::StopFlag;
use keephouse_docker::LocalCluster;

use crate::backend::migrate::{CheckReport, Comparison, Goal, Plan, Status};
use crate::backend::{
    Backend, BackupPlace, Change, Live, Made, Migrations, Prepared, Target, Verdict, Wish, backup, doctor, local,
};
use crate::reach::Reach;
use crate::{inspect, migrations, ops};

/// Every operation.
#[derive(Clone, Default)]
pub struct Operations {
    /// Stands at the front of the names of local clusters in Docker, in place of `kh-`. For tests.
    pub prefix: Option<String>,
    /// Work on this cluster, and not on the one that the configuration leads to. For tests.
    pub reach: Option<Reach>,
}

impl Operations {
    async fn reach(&self, target: &Target) -> Result<Reach> {
        self.reach_database(target, None).await
    }

    async fn reach_database(&self, target: &Target, database: Option<&str>) -> Result<Reach> {
        match &self.reach {
            Some(reach) => Ok(reach.clone()),
            None => Reach::in_database(target, database).await,
        }
    }

    async fn reach_for(&self, target: &Target, files: &Migrations) -> Result<Reach> {
        self.reach_database(target, files.database.as_deref()).await
    }

    fn local(&self, target: &Target) -> Result<LocalCluster> {
        let cluster = LocalCluster::new(target.cluster.as_str())?;
        match &self.prefix {
            Some(prefix) => cluster.with_prefix(prefix),
            None => Ok(cluster),
        }
    }

    async fn migrate(&self, target: &Target, files: &Migrations, change: &Change, live: Live) -> Result<Prepared> {
        // Whether the files are good is found out before anything looks at the cluster. The same goes for the others.
        let set = migrations::read(files)?;
        migrations::prepare(&self.reach_for(target, files).await?, target, change, &set, live).await
    }
}

/// For commands that only look, and tell nothing before their answer.
fn quietly() -> Live {
    Live { events: std::sync::Arc::new(Silent), stop: StopFlag::default() }
}

#[async_trait]
impl Backend for Operations {
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
        match change {
            Change::Migrate { files, .. } | Change::RepairHosts(files) => {
                self.migrate(target, files, change, live).await
            }
            _ => ops::prepare(&self.reach(target).await?, target, change, live).await,
        }
    }

    async fn begin(&self, target: &Target, change: &Change, shown: &Prepared, live: Live) -> Result<Prepared> {
        match change {
            Change::Migrate { files, .. } | Change::RepairHosts(files) => {
                self.migrate(target, files, change, live).await
            }
            _ => ops::begin(&self.reach(target).await?, target, change, shown, live).await,
        }
    }

    async fn status(&self, target: &Target) -> Result<doctor::ClusterStatus> {
        inspect::status(&self.reach(target).await?, target).await
    }

    async fn doctor(&self, target: &Target, wanted: &[String]) -> Result<doctor::Report> {
        inspect::doctor(self.reach(target), target, wanted).await
    }

    async fn backups(&self, target: &Target, place: &BackupPlace) -> Result<backup::Catalogue> {
        let place = ops::place(target, place)?;
        keephouse_ops::backup::list(&self.reach(target).await?.op_cx(target, quietly()), &place).await
    }

    async fn verify_backup(
        &self,
        target: &Target,
        place: &BackupPlace,
        name: &str,
        depth: backup::Depth,
    ) -> Result<backup::Report> {
        let place = ops::place(target, place)?;
        let cx = self.reach(target).await?.op_cx(target, quietly());
        keephouse_ops::backup::verify(&cx, &place, name, depth).await
    }

    async fn plan_migrations(&self, target: &Target, files: &Migrations, goal: &Goal) -> Result<Plan> {
        let set = migrations::read(files)?;
        migrations::plan(&self.reach_for(target, files).await?, target, files, &set, goal).await
    }

    async fn migrations(&self, target: &Target, files: &Migrations) -> Result<Status> {
        let set = migrations::read(files)?;
        migrations::status(&self.reach_for(target, files).await?, target, files, &set).await
    }

    async fn check_migrations(&self, target: &Target, files: &Migrations) -> Result<CheckReport> {
        let set = migrations::read(files)?;
        migrations::check(&self.reach_for(target, files).await?, target, files, &set).await
    }

    async fn compare_hosts(&self, target: &Target, files: &Migrations) -> Result<Comparison> {
        let set = migrations::read(files)?;
        migrations::compare(&self.reach_for(target, files).await?, target, files, &set).await
    }

    async fn settle_migration(&self, target: &Target, files: &Migrations, verdict: &Verdict) -> Result<()> {
        let set = migrations::read(files)?;
        migrations::settle(&self.reach_for(target, files).await?, target, files, &set, verdict).await
    }

    async fn make_migration(&self, target: &Target, files: &Migrations, wish: &Wish) -> Result<Made> {
        let declared = migrations::declared(files, wish)?;
        migrations::make(&self.reach_for(target, files).await?, target, files, &declared, wish).await
    }

    async fn local_up(&self, target: &Target, wanted: local::Wanted) -> Result<()> {
        let cluster = self.local(target)?;
        let (shape, version) = cluster.resolve(wanted).await?;
        cluster.up(shape, &version).await.map(drop)
    }

    async fn local_down(&self, target: &Target) -> Result<()> {
        self.local(target)?.down().await
    }

    async fn local_status(&self, target: &Target) -> Result<Vec<local::LocalNode>> {
        self.local(target)?.status().await
    }
}
