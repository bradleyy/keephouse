//! Where the operations plug in. The shell parses, shows, asks and reports; a [`Backend`] knows the cluster.
//!
//! The modules below hold what the operations take and answer.

pub mod backup;
pub mod doctor;
pub mod local;
pub mod migrate;
pub mod nodes;

use std::fmt;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Version;
use keephouse_core::config::ClusterConfig;
use keephouse_core::event::EventSink;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{OpCx, Plan, StopFlag};
use keephouse_core::{ClusterName, Error, Node, Result};
use serde::{Serialize, Serializer};

use nodes::{NewRoles, Restart, Service};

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
    LocalUp(local::Wanted),
    LocalDown,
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
    /// The one node the change is about. Its name is what the operator types to agree to a step that cannot be
    /// undone; without a node it is the cluster's name, or the database's for a migration. A node that is removed after
    /// the provider has forgotten its machine is not here, and goes by the name that the operator gave.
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

/// The operations behind the commands. A method that is not written yet says so and fails.
#[async_trait]
pub trait Backend: Send + Sync {
    /// Look at the cluster and plan `change`, to show it. Must not change anything and must not take the lock: the
    /// operator may read the plan for an hour, or want nothing but the plan.
    async fn prepare(&self, _target: &Target, _change: &Change, _live: Live) -> Result<Prepared> {
        not_built()
    }

    /// Take the lock, then look at the cluster and plan `change` again. The shell calls this once the operator has
    /// agreed to what `prepare` planned, which is `shown`. It runs the new plan if that is the same, and otherwise
    /// refuses. `shown` is for what `prepare` has settled and a second look would settle in another way, such as a name
    /// that is a moment.
    ///
    /// The shell gives the lock back with `cx.lease.release()`, whatever becomes of the plan, unless a step may still
    /// be running on its node. When this fails after it took the lock, it has to give it back itself. After a Ctrl-C
    /// the shell sets `live.stop` and waits for the answer, so while this waits for another holder of the lock it
    /// should look at that flag. The lease of a migration takes its lock when the first step starts, and the engine
    /// compares its plan with the files once more then.
    async fn begin(&self, _target: &Target, _change: &Change, _shown: &Prepared, _live: Live) -> Result<Prepared> {
        not_built()
    }

    async fn status(&self, _target: &Target) -> Result<doctor::ClusterStatus> {
        not_built()
    }

    fn checks(&self) -> Result<Vec<doctor::Listed>> {
        not_built()
    }

    /// `wanted` names checks or groups of them. Empty is every check. A name that fits none is an error.
    async fn doctor(&self, _target: &Target, _wanted: &[String]) -> Result<doctor::Report> {
        not_built()
    }

    async fn backups(&self, _target: &Target, _place: &BackupPlace) -> Result<backup::Catalogue> {
        not_built()
    }

    async fn verify_backup(
        &self,
        _target: &Target,
        _place: &BackupPlace,
        _backup: &str,
        _depth: backup::Depth,
    ) -> Result<backup::Report> {
        not_built()
    }

    /// What `goal` would run. A plan with refusals is an answer here, and an error of [`Backend::prepare`].
    ///
    /// Here and below a folder that is missing or empty is refused with the rule `no-files`: in a deployment it was
    /// forgotten.
    async fn plan_migrations(
        &self,
        _target: &Target,
        _files: &Migrations,
        _goal: &migrate::Goal,
    ) -> Result<migrate::Plan> {
        not_built()
    }

    async fn migrations(&self, _target: &Target, _files: &Migrations) -> Result<migrate::Status> {
        not_built()
    }

    async fn check_migrations(&self, _target: &Target, _files: &Migrations) -> Result<migrate::CheckReport> {
        not_built()
    }

    /// How the hosts are now. The shell also asks this after [`Change::RepairHosts`], to see what is left.
    async fn compare_hosts(&self, _target: &Target, _files: &Migrations) -> Result<migrate::Comparison> {
        not_built()
    }

    async fn settle_migration(&self, _target: &Target, _files: &Migrations, _verdict: &Verdict) -> Result<()> {
        not_built()
    }

    /// Write an empty migration file and return its path. The folder may be missing.
    async fn new_migration(&self, _dir: &Path, _name: &str) -> Result<PathBuf> {
        not_built()
    }

    /// Draft the migration that is missing, and write it unless `wish.check` is set. The folder may be missing.
    async fn make_migration(&self, _target: &Target, _files: &Migrations, _wish: &Wish) -> Result<Made> {
        not_built()
    }

    async fn local_status(&self, _target: &Target) -> Result<Vec<local::LocalNode>> {
        not_built()
    }
}

pub(crate) fn not_built<T>() -> Result<T> {
    Err(Error::Other("this version of kh cannot do that yet. Nothing was looked at or changed".into()))
}
