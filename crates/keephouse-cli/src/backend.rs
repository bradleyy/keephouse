//! Where the operations plug in. The shell parses, shows, asks and reports; a [`Backend`] knows the cluster.

use std::fmt;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Version;
use keephouse_core::config::ClusterConfig;
use keephouse_core::event::EventSink;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{OpCx, Plan, StopFlag};
use keephouse_core::{ClusterName, Node, Result};
pub use keephouse_docker as local;
pub use keephouse_ops::backup;
pub use keephouse_ops::observe::Service;
pub use keephouse_ops::roll::Restart;
pub use keephouse_ops::scale::NewRoles;
use serde::{Serialize, Serializer};

pub mod doctor {
    pub use keephouse_doctor::report::{Checked, Counts, Listed, Outcome, Problem, Report, Silenced, Unchecked};
    pub use keephouse_doctor::status::{
        ClusterStatus, Difference, DiskStatus, Health, KeeperHealth, KeeperStatus, NodeStatus, Probe, ServerStatus,
        ShardStatus, TableStatus,
    };
}

pub mod migrate {
    pub use keephouse_migrate::action::Rewrites;
    pub use keephouse_migrate::catchup::report::{Cause, Comparison, Gap, Outstanding, Remedy, What};
    pub use keephouse_migrate::generate::{Answers, Draft, DraftStep, Question};
    pub use keephouse_migrate::report::{
        CheckReport, Cost, FORMAT, Holder, MigrationStatus, Plan, PlannedMigration, PlannedStep, Problem, State,
        Status, Stopped, Unchecked, Undo, Wait,
    };
    pub use keephouse_migrate::{Direction, Goal, Route, Ruling, StepId};
}

/// The cluster a command works on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub cluster: ClusterName,
    pub config: ClusterConfig,
    /// The file that `config` is from. `None` for `kh local`, which reads no file.
    pub config_file: Option<PathBuf>,
}

/// A command that changes something, and so is planned, shown and confirmed first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    ReplaceNode {
        node: String,
        policy: RemovalPolicy,
    },
    AddNode(NewRoles),
    RemoveNode {
        node: String,
        policy: RemovalPolicy,
    },
    Restart(Restart),
    Upgrade {
        service: Service,
        /// Four numbers, or a line such as `26.8`. Only the nodes can say which version that is.
        version: String,
        downgrade: bool,
        accept_outage: bool,
    },
    /// The second half of an upgrade, after which there is no way back.
    FinishUpgrade {
        accept_outage: bool,
    },
    /// Give up an operation that was interrupted and that nobody will finish.
    Abandon,
    CreateBackup {
        place: BackupPlace,
        kind: backup::Kind,
    },
    RestoreBackup {
        place: BackupPlace,
        backup: String,
        wanted: backup::Wanted,
    },
    PruneBackups {
        place: BackupPlace,
        /// How many full backups stay, with what is built on them.
        keep: NonZeroU32,
    },
    Migrate {
        files: Migrations,
        goal: migrate::Goal,
    },
    /// Bring hosts up to date that missed a migration.
    RepairHosts(Migrations),
}

/// Where backups are. Their region is in the configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupPlace {
    /// For example `s3://bucket/prefix`.
    pub location: String,
    /// The cluster whose backups they are. To restore into another cluster, this is the old one.
    pub cluster: ClusterName,
}

/// Migration files, where they run, and how patient a run is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migrations {
    pub dir: PathBuf,
    /// `None` is the default database of the ClickHouse user.
    pub database: Option<String>,
    /// How long to wait for another run that is alive. `None` leaves it to the engine.
    pub wait: Option<Duration>,
    /// Hosts that are down and may miss this.
    pub leave_behind: Vec<String>,
}

/// What a person says about a migration whose end nobody saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    pub migration: String,
    /// `None` is the whole migration.
    pub step: Option<usize>,
    pub ruling: migrate::Ruling,
}

/// The migration that a declared schema needs. The schema may hold keys, so `Debug` leaves it out.
#[derive(Clone, PartialEq, Eq)]
pub struct Wish {
    /// JSON, as `keephouse_migrate::generate::Schema` reads it.
    pub schema: String,
    pub answers: migrate::Answers,
    /// `None` takes the name that the draft has.
    pub name: Option<String>,
    /// Write nothing, and refuse when a migration is missing (`Draft::check`).
    pub check: bool,
}

impl fmt::Debug for Wish {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("Wish");
        f.field("answers", &self.answers).field("name", &self.name).field("check", &self.check).finish_non_exhaustive()
    }
}

/// The answer to a [`Wish`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Made {
    #[serde(flatten)]
    pub draft: migrate::Draft,
    /// Where it was written. `None` when nothing is missing.
    pub file: Option<PathBuf>,
}

/// What a backend must put into the [`OpCx`] it builds, so that events are shown and Ctrl-C works.
#[derive(Clone)]
pub struct Live {
    pub events: Arc<dyn EventSink>,
    pub stop: StopFlag,
}

/// A change that is ready to run.
pub struct Prepared {
    pub plan: Plan,
    /// Its lease is the lock only when it comes from [`Backend::begin`].
    pub cx: OpCx,
    /// The one node the change is about, whose name the operator types to agree to what cannot be undone. Without one
    /// it is the name of the cluster, or of the database. A node to remove whose machine is forgotten is not here.
    pub node: Option<Node>,
    /// An earlier run of this operation did not finish, and this one goes on from there.
    pub resumed: bool,
    pub details: Option<Details>,
}

/// What the operator has to know before agreeing, and the titles of the steps do not say.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Details {
    /// The name that [`Change::CreateBackup`] has thought of.
    Backup { name: String },
    /// What the version of [`Change::Upgrade`] stands for. A release line gets new versions all the time.
    Version {
        #[serde(serialize_with = "as_text")]
        version: Version,
    },
    /// What [`Change::Migrate`] costs, and whether it can be undone.
    Migrations(migrate::Plan),
    /// Why [`Change::RepairHosts`] is needed, and its statements.
    Hosts(migrate::Comparison),
}

fn as_text<S: Serializer>(version: &Version, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(version)
}

/// The operations behind the commands. Tests put prepared answers in their place.
#[async_trait]
pub trait Backend: Send + Sync {
    /// Plan `change`, to show it. Changes nothing and takes no lock: the operator may read the plan for an hour.
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared>;

    /// Take the lock and plan `change` again, once the operator has agreed to `shown`, which settles what a second look
    /// would decide in another way, such as a name that is a moment. The shell refuses a plan that is another one now.
    ///
    /// The shell releases the lock. When this fails, it has to do that itself, and while it waits it has to look at
    /// `live.stop`. The lease of a migration takes its lock when the first step starts.
    async fn begin(&self, target: &Target, change: &Change, shown: &Prepared, live: Live) -> Result<Prepared>;

    async fn status(&self, target: &Target) -> Result<doctor::ClusterStatus>;

    /// `wanted` names checks or groups of them. Empty is every check. A name that fits none is an error.
    async fn doctor(&self, target: &Target, wanted: &[String]) -> Result<doctor::Report>;

    async fn backups(&self, target: &Target, place: &BackupPlace) -> Result<backup::Catalogue>;

    async fn verify_backup(
        &self,
        target: &Target,
        place: &BackupPlace,
        backup: &str,
        depth: backup::Depth,
    ) -> Result<backup::Report>;

    /// What `goal` would run. A plan with refusals is an answer here, and an error of [`Backend::prepare`]. A folder
    /// without files is refused, here and below: in a deployment it was forgotten.
    async fn plan_migrations(&self, target: &Target, files: &Migrations, goal: &migrate::Goal)
    -> Result<migrate::Plan>;

    async fn migrations(&self, target: &Target, files: &Migrations) -> Result<migrate::Status>;

    async fn check_migrations(&self, target: &Target, files: &Migrations) -> Result<migrate::CheckReport>;

    /// How the hosts are now. The shell also asks this after [`Change::RepairHosts`], to see what is left.
    async fn compare_hosts(&self, target: &Target, files: &Migrations) -> Result<migrate::Comparison>;

    async fn settle_migration(&self, target: &Target, files: &Migrations, verdict: &Verdict) -> Result<()>;

    /// Draft the migration that is missing, and write it unless `wish.check` is set. The folder may be missing.
    async fn make_migration(&self, target: &Target, files: &Migrations, wish: &Wish) -> Result<Made>;

    async fn local_up(&self, target: &Target, wanted: local::Wanted) -> Result<()>;

    async fn local_down(&self, target: &Target) -> Result<()>;

    async fn local_status(&self, target: &Target) -> Result<Vec<local::LocalNode>>;
}
