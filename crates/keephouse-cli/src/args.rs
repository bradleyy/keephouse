//! The commands and flags of `kh`.

use std::num::NonZeroU32;
use std::path::PathBuf;

use clap::builder::NonEmptyStringValueParser;
use clap::{Args, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;
use keephouse_core::check::Severity;
use keephouse_core::guard::RemovalPolicy;

const EXIT_CODES: &str = "\
Exit codes:
  0   done
  1   failed, or something could not be checked
  2   kh doctor found problems
  65  refused before changing anything
  69  another run holds the lock
  75  stopped part way; run the same command again to continue

Example:
  kh status --cluster prod";

/// Run ClickHouse clusters on your own EC2 machines, and migrate their schemas.
#[derive(Debug, Parser)]
#[command(name = "kh", version, after_help = EXIT_CODES, subcommand_required = true, arg_required_else_help = true)]
pub struct Cli {
    #[command(flatten)]
    pub global: Global,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Args)]
#[command(next_help_heading = "Global options")]
pub struct Global {
    /// Cluster to work on. Not needed when kh.toml has only one
    #[arg(long, global = true, value_name = "NAME", value_parser = NonEmptyStringValueParser::new())]
    pub cluster: Option<String>,

    /// Config file. Otherwise KH_CONFIG, then kh.toml here or in a folder above, then ~/.config/keephouse/kh.toml
    #[arg(long, global = true, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// Print JSON: one object, or one line per event. Never asks questions
    #[arg(long, global = true)]
    pub json: bool,

    /// Do not ask. A step that cannot be undone also needs --confirm
    #[arg(long, short, global = true)]
    pub yes: bool,

    /// Show what would happen, then stop, even with --yes
    #[arg(long, global = true)]
    pub plan: bool,

    /// Print more about what kh is doing
    #[arg(long, short, global = true)]
    pub verbose: bool,

    /// Print without colour. NO_COLOR does the same
    #[arg(long, global = true)]
    pub no_color: bool,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Show nodes, shards, replicas, Keeper, versions and lag
    #[command(after_help = "\
Exits with 1 when something could not be asked. To judge what it shows, use kh doctor.

Example:
  kh status --cluster prod")]
    Status,

    /// Look for problems. Changes nothing
    #[command(after_help = "\
Exits with 2 when it finds problems, and with 1 when it finds none but could not make every check.

Example:
  kh doctor --fail-on warning")]
    Doctor(Doctor),

    /// Replace, add or remove a node
    #[command(subcommand, after_help = "Example:\n  kh node replace ch-1-2 --plan")]
    Node(NodeCommand),

    /// Restart ClickHouse or Keeper, one node at a time
    #[command(after_help = "Example:\n  kh restart --node ch-1-2")]
    Restart {
        /// Restart only this node, by name or id
        #[arg(long, value_parser = NonEmptyStringValueParser::new())]
        node: Option<String>,
        /// Restart Keeper, not the ClickHouse servers
        #[arg(long)]
        keeper: bool,
        #[command(flatten)]
        outage: Outage,
        #[command(flatten)]
        consent: Consent,
    },

    /// Upgrade ClickHouse or Keeper, one node at a time
    #[command(after_help = "\
Until you run it with --finish, the servers write nothing that the old version could not read.

Example:
  kh upgrade 26.8.74.6 --plan")]
    Upgrade {
        /// ClickHouse version, such as 26.8.74.6, or 26.8 for the newest of that line
        #[arg(value_parser = version, required_unless_present = "finish")]
        version: Option<String>,
        /// Upgrade Keeper, not the ClickHouse servers. There is no way back after this
        #[arg(long)]
        keeper: bool,
        /// Go back to an older version. It may not read everything that the newer one wrote
        #[arg(long, conflicts_with = "keeper")]
        downgrade: bool,
        /// End an upgrade: let the servers use what is new. There is no way back after this
        #[arg(long, conflicts_with_all = ["version", "keeper", "downgrade"])]
        finish: bool,
        #[command(flatten)]
        outage: Outage,
        #[command(flatten)]
        consent: Consent,
    },

    /// Give up an operation that stopped part way and that you will not finish
    #[command(after_help = "\
Nothing that it has done is taken back. A server that is fit gets its clients back, and the
cluster is free for other operations. If more than one is unfinished, this is about one of
them, and the next run about the next.

Example:
  kh abandon --plan")]
    Abandon {
        #[command(flatten)]
        consent: Consent,
    },

    /// Create, check, restore and prune backups
    #[command(subcommand, after_help = "Example:\n  kh backup list --location s3://my-bucket/clickhouse")]
    Backup(BackupCommand),

    /// Write and run ClickHouse schema migrations
    #[command(subcommand, after_help = "Example:\n  kh migrate plan --cluster prod")]
    Migrate(MigrateCommand),

    /// Run a small cluster in Docker on this machine, to try kh out
    #[command(
        subcommand,
        after_help = "\
These commands do not read kh.toml. --cluster names the local cluster; without it the name is local.

Example:
  kh local up"
    )]
    Local(LocalCommand),

    /// Print a completion script for your shell
    #[command(after_help = "Example:\n  kh completions zsh > ~/.zfunc/_kh")]
    Completions { shell: Shell },
}

#[derive(Debug, Args)]
pub struct Doctor {
    /// Make only these checks, by id or by group, such as replication/lag or replication
    #[arg(value_name = "CHECK", value_parser = NonEmptyStringValueParser::new())]
    pub checks: Vec<String>,

    /// Exit with 2 on problems this bad or worse
    #[arg(long, value_enum, default_value = "critical", value_name = "SEVERITY")]
    pub fail_on: FailOn,

    /// List the checks and stop. Needs no cluster
    #[arg(long, conflicts_with = "checks")]
    pub list: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum FailOn {
    Info,
    Warning,
    Critical,
}

impl From<FailOn> for Severity {
    fn from(level: FailOn) -> Self {
        match level {
            FailOn::Info => Self::Info,
            FailOn::Warning => Self::Warning,
            FailOn::Critical => Self::Critical,
        }
    }
}

/// Consent to a step that cannot be undone, given ahead of time.
#[derive(Debug, Args)]
pub struct Consent {
    /// With --yes, agree to what cannot be undone: repeat the name of the node, of the database that is
    /// migrated, or otherwise of the cluster
    #[arg(long, value_name = "NAME", value_parser = NonEmptyStringValueParser::new())]
    pub confirm: Option<String>,
}

/// Consent to rows that nobody can read for a while.
#[derive(Debug, Args)]
pub struct Outage {
    /// Go on when some rows are on one server only. Nobody can read them while it restarts
    #[arg(long, conflicts_with = "keeper")]
    pub accept_outage: bool,
}

/// Losses only the operator can accept.
#[derive(Debug, Args)]
pub struct Accept {
    /// Go on when the node cannot be asked whether it holds data no other replica has
    #[arg(long)]
    pub accept_unknown_parts: bool,

    /// Give up this many data parts that the other replicas still wait for. The refusal says how many there are
    #[arg(long, value_name = "COUNT", default_value_t = 0, hide_default_value = true)]
    pub accept_lost_parts: usize,

    /// Go on when tables on the node have no copy elsewhere. Their data is lost
    #[arg(long)]
    pub accept_unreplicated_loss: bool,
}

impl From<Accept> for RemovalPolicy {
    fn from(accept: Accept) -> Self {
        Self {
            accept_unknown_parts: accept.accept_unknown_parts,
            accept_lost_parts: accept.accept_lost_parts,
            accept_unreplicated_loss: accept.accept_unreplicated_loss,
            ..Self::default()
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum NodeCommand {
    /// Put a new machine in a node's place
    #[command(after_help = "Example:\n  kh node replace ch-1-2 --plan")]
    Replace {
        /// Node to replace, by name or id
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        node: String,
        #[command(flatten)]
        accept: Accept,
        #[command(flatten)]
        consent: Consent,
    },

    /// Add a replica to a shard, a member to Keeper, or a node that is both
    #[command(after_help = "Example:\n  kh node add --shard 1")]
    Add {
        /// Shard that gets the new replica
        #[arg(long, required_unless_present = "keeper", value_parser = NonEmptyStringValueParser::new())]
        shard: Option<String>,
        /// Run Keeper on the new node
        #[arg(long)]
        keeper: bool,
        #[command(flatten)]
        consent: Consent,
    },

    /// Take a node out of the cluster and destroy its machine
    #[command(after_help = "Example:\n  kh node remove ch-1-3 --yes --confirm ch-1-3")]
    Remove {
        /// Node to remove, by name or id
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        node: String,
        #[command(flatten)]
        accept: Accept,
        #[command(flatten)]
        consent: Consent,
    },
}

/// Where backups are kept.
#[derive(Debug, Args)]
pub struct At {
    /// Where the backups are kept, such as s3://my-bucket/clickhouse. Otherwise `backups` in kh.toml
    #[arg(long, value_name = "ADDRESS", value_parser = NonEmptyStringValueParser::new())]
    pub location: Option<String>,
}

/// Whose backups they are.
#[derive(Debug, Args)]
pub struct Of {
    /// Cluster that the backups are of, when it is not the one to work on
    #[arg(long, value_name = "NAME", value_parser = NonEmptyStringValueParser::new())]
    pub from_cluster: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum BackupCommand {
    /// Make a backup
    #[command(after_help = "\
A cron job needs --yes, because nobody can be asked there.

Example:
  kh backup create --location s3://my-bucket/clickhouse")]
    Create {
        /// Save only what the newest full backup does not have. It cannot be restored without that one
        #[arg(long)]
        incremental: bool,
        #[command(flatten)]
        at: At,
        #[command(flatten)]
        consent: Consent,
    },

    /// List backups
    #[command(after_help = "\
Exits with 1 when an entry of the list cannot be read.

Example:
  kh backup list --location s3://my-bucket/clickhouse")]
    List {
        #[command(flatten)]
        at: At,
        #[command(flatten)]
        of: Of,
    },

    /// Check that a backup is complete, and say what that proves
    #[command(after_help = "\
Exits with 2 when the backup is damaged, and with 1 when --contents cannot read a table.
ClickHouse reads only those of the MergeTree family in a backup.

Example:
  kh backup verify 20261224T014327Z-full --location s3://my-bucket/clickhouse")]
    Verify {
        /// Backup name, from `kh backup list`
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        backup: String,
        /// Read every table and compare it with its checksums. Takes as long as a restore
        #[arg(long)]
        contents: bool,
        #[command(flatten)]
        at: At,
        #[command(flatten)]
        of: Of,
    },

    /// Restore a backup into a cluster with the same shards
    #[command(after_help = "\
Without --table it restores everything: tables, users, rights and functions.

Example:
  kh backup restore 20261224T014327Z-full --table shop.orders --location s3://my-bucket/clickhouse --plan")]
    Restore {
        /// Backup name, from `kh backup list`
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        backup: String,
        /// Restore only this table. Repeat it for more
        #[arg(long = "table", value_name = "DATABASE.TABLE", value_parser = table)]
        tables: Vec<(String, String)>,
        /// Add the rows to tables that have some already. Rows that are in both are there twice then
        #[arg(long)]
        into_tables_with_rows: bool,
        #[command(flatten)]
        at: At,
        #[command(flatten)]
        of: Of,
        #[command(flatten)]
        consent: Consent,
    },

    /// Delete old backups
    #[command(after_help = "Example:\n  kh backup prune --keep 7 --location s3://my-bucket/clickhouse")]
    Prune {
        /// How many of the newest full backups to keep. Incremental ones go with the full one they need
        #[arg(long, value_name = "COUNT")]
        keep: NonZeroU32,
        #[command(flatten)]
        at: At,
        #[command(flatten)]
        consent: Consent,
    },
}

/// Where migration files are.
#[derive(Debug, Args)]
pub struct Dir {
    /// Folder with the migration files
    #[arg(long, value_name = "FOLDER", default_value = "migrations")]
    pub dir: PathBuf,
}

/// Where migration files are, and where they run.
#[derive(Debug, Args)]
pub struct Files {
    #[command(flatten)]
    pub folder: Dir,
    /// Database to migrate. Otherwise `database` in kh.toml, or else the default one of the ClickHouse user
    #[arg(long, value_name = "NAME", value_parser = NonEmptyStringValueParser::new())]
    pub database: Option<String>,
}

/// How a run copes with others and with hosts that are away.
#[derive(Debug, Args)]
pub struct Patience {
    /// How long to wait for another run that is alive [default: 600]
    #[arg(long, value_name = "SECONDS")]
    pub wait: Option<u64>,
    /// Go on without this host, which is down. `kh migrate repair` brings it up to date. Repeat it for more
    #[arg(long, value_name = "HOST", value_parser = NonEmptyStringValueParser::new())]
    pub leave_behind: Vec<String>,
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false)]
pub struct Ruling {
    /// Every host has its effect
    #[arg(long)]
    pub done: bool,
    /// No host has any of it
    #[arg(long)]
    pub not_run: bool,
}

#[derive(Debug, Subcommand)]
pub enum MigrateCommand {
    /// Write an empty migration file to fill in
    #[command(after_help = "Example:\n  kh migrate new add_events_table")]
    New {
        /// Short name for the migration
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        name: String,
        #[command(flatten)]
        files: Dir,
    },

    /// Write the migration that a declared schema needs. Works in a database of its own
    #[command(after_help = "Example:\n  kh migrate make --schema schema.json --renamed events.sku=code")]
    Make {
        /// Name for the file, without its number. Otherwise it is named after what it does
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        name: Option<String>,
        /// The declared schema as JSON, or - to read it from standard input
        #[arg(long, value_name = "FILE")]
        schema: PathBuf,
        /// Say that a table or `table.column` has a new name. Repeat it for more
        #[arg(long, value_name = "OLD=NEW", value_parser = renamed)]
        renamed: Vec<(String, String)>,
        /// Say that a table or `table.column` is really gone. Repeat it for more
        #[arg(long, value_name = "NAME", value_parser = NonEmptyStringValueParser::new())]
        dropped: Vec<String>,
        /// Write nothing, and fail if a migration is missing
        #[arg(long)]
        check: bool,
        #[command(flatten)]
        files: Files,
    },

    /// Show what apply would run and what it would cost. Changes nothing
    #[command(after_help = "Example:\n  kh migrate plan --cluster prod")]
    Plan {
        /// Stop after this one
        migration: Option<String>,
        #[command(flatten)]
        files: Files,
    },

    /// Run the pending migrations on every replica
    #[command(after_help = "Example:\n  kh migrate apply --cluster prod")]
    Apply {
        /// Stop after this one
        migration: Option<String>,
        #[command(flatten)]
        files: Files,
        #[command(flatten)]
        patience: Patience,
        #[command(flatten)]
        consent: Consent,
    },

    /// Take a migration back, and all that need it
    #[command(after_help = "Example:\n  kh migrate down 0002_add_sku --plan")]
    Down {
        /// The one to take back
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        migration: String,
        #[command(flatten)]
        files: Files,
        #[command(flatten)]
        patience: Patience,
        #[command(flatten)]
        consent: Consent,
    },

    /// Show which migrations have run
    #[command(after_help = "\
Exits with 1 when a host could not be asked, or was left behind.

Example:
  kh migrate status --cluster prod")]
    Status {
        #[command(flatten)]
        files: Files,
    },

    /// Compare the hosts with the migrations and with each other. Changes nothing
    #[command(after_help = "\
Exits with 2 when it finds problems, and with 1 when it finds none but could not check everything.

Example:
  kh migrate check --cluster prod")]
    Check {
        #[command(flatten)]
        files: Files,
    },

    /// Bring hosts up to date that missed a migration, such as a new one
    #[command(after_help = "\
Exits with 1 when a host is not up to date afterwards.

Example:
  kh migrate repair --cluster prod --plan")]
    Repair {
        #[command(flatten)]
        files: Files,
        #[command(flatten)]
        patience: Patience,
        #[command(flatten)]
        consent: Consent,
    },

    /// Say what is true about a step when nobody else can tell. Cleans up after a rebuild that you give up
    #[command(after_help = "\
Without --step it is about the whole migration: --done counts it as applied, --not-run as never applied.

Example:
  kh migrate settle 0002_add_sku --step 3 --done")]
    Settle {
        /// The migration that stopped
        #[arg(value_parser = NonEmptyStringValueParser::new())]
        migration: String,
        /// Only this step
        #[arg(long, value_name = "NUMBER")]
        step: Option<usize>,
        #[command(flatten)]
        ruling: Ruling,
        #[command(flatten)]
        files: Files,
        #[command(flatten)]
        patience: Patience,
    },
}

#[derive(Debug, Subcommand)]
pub enum LocalCommand {
    /// Start the local cluster
    #[command(after_help = "\
What you do not say stays as it is. A new cluster gets 1 shard with 2 replicas, 1 Keeper member and
ClickHouse 26.8.74.6. kh never takes the only Keeper member down. To try that, ask for 3.

Example:
  kh local up --shards 2 --version 26.3")]
    Up {
        /// How many shards
        #[arg(long, value_name = "COUNT", value_parser = clap::value_parser!(u32).range(1..))]
        shards: Option<u32>,
        /// How many replicas each shard has
        #[arg(long, value_name = "COUNT", value_parser = clap::value_parser!(u32).range(1..))]
        replicas: Option<u32>,
        /// How many Keeper members
        #[arg(long, value_name = "COUNT", value_parser = clap::value_parser!(u32).range(1..))]
        keepers: Option<u32>,
        /// ClickHouse version, such as 26.8 or 26.8.74.6
        #[arg(long, value_parser = version)]
        version: Option<String>,
        #[command(flatten)]
        consent: Consent,
    },

    /// Destroy the local cluster and its data
    #[command(after_help = "Example:\n  kh local down --yes --confirm local")]
    Down {
        #[command(flatten)]
        consent: Consent,
    },

    /// Show the local cluster
    #[command(after_help = "\
Exits with 1 when a node is not well, or there is none.

Example:
  kh local status")]
    Status,
}

fn version(text: &str) -> Result<String, String> {
    let parts: Vec<_> = text.split('.').collect();
    let numeric = parts.iter().all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    if numeric && [2, 4].contains(&parts.len()) {
        Ok(text.to_owned())
    } else {
        Err("a version looks like 26.8 or 26.8.74.6".into())
    }
}

fn table(text: &str) -> Result<(String, String), String> {
    pair(text, '.').ok_or_else(|| "write it as DATABASE.TABLE".into())
}

fn renamed(text: &str) -> Result<(String, String), String> {
    pair(text, '=').ok_or_else(|| "write it as OLD=NEW, such as events.sku=code".into())
}

fn pair(text: &str, between: char) -> Option<(String, String)> {
    let (first, second) = text.split_once(between)?;
    (!first.is_empty() && !second.is_empty()).then(|| (first.to_owned(), second.to_owned()))
}

#[cfg(test)]
mod messages;

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn the_definitions_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn a_version_is_only_numbers_and_dots() {
        for good in ["26.8", "26.8.74.6"] {
            assert_eq!(version(good), Ok(good.into()));
        }
        for bad in ["", "26", "latest", "26.8-lts", "26..8", "26.8.74", "1.2.3.4.5", "26.8;reboot", "26.8 "] {
            assert!(version(bad).is_err(), "{bad}");
        }
    }

    /// What is wrong here would otherwise be found only when the cluster was asked.
    #[test]
    fn flags_that_belong_together() {
        let parses = |line: &str| Cli::try_parse_from(format!("kh {line}").split_whitespace()).is_ok();
        for line in [
            "local up",
            "local up --shards 1 --replicas 1 --keepers 3 --version 26.3",
            "node add --shard 1",
            "node add --keeper",
            "node add --shard 1 --keeper",
            "restart --keeper --node a",
            "restart --accept-outage",
            "upgrade 26.8 --keeper",
            "upgrade 26.8 --downgrade --accept-outage",
            "upgrade --finish --accept-outage",
            "doctor node replication/lag",
            "backup restore a --table shop.orders --table shop..inner.x",
            "migrate make --schema - --renamed a=b --renamed c.d=e --dropped f --check",
            "migrate settle a --done",
            "migrate settle a --step 2 --not-run",
        ] {
            assert!(parses(line), "{line}");
        }
        for line in [
            "local up --shards 0",
            "local up --replicas 0",
            "local up --keepers -1",
            "local up --version latest",
            "node add",
            "restart --keeper --accept-outage",
            "upgrade",
            "upgrade 26.8 --finish",
            "upgrade --finish --keeper",
            "upgrade 26.8 --keeper --downgrade",
            "doctor node --list",
            "backup prune --keep 0",
            "backup restore a --table orders",
            "backup restore a --table .orders",
            "migrate make",
            "migrate make --schema x --renamed a",
            "migrate make --schema x --renamed a=",
            "migrate down",
            "migrate settle a",
            "migrate settle a --done --not-run",
        ] {
            assert!(!parses(line), "{line}");
        }
    }

    #[test]
    fn the_flags_for_a_loss_are_only_where_one_can_happen() {
        fn walk(command: &clap::Command, path: &str, found: &mut Vec<String>) {
            for sub in command.get_subcommands() {
                walk(sub, &format!("{path} {}", sub.get_name()), found);
            }
            if command.get_arguments().any(|a| a.get_id() == "accept_unreplicated_loss") {
                found.push(path.to_owned());
            }
        }
        let mut found = Vec::new();
        walk(&Cli::command(), "kh", &mut found);
        assert_eq!(found, ["kh node replace", "kh node remove"]);
    }

    #[test]
    fn accepting_a_loss_never_lowers_the_replica_rule() {
        let policy = RemovalPolicy::from(Accept {
            accept_unknown_parts: true,
            accept_lost_parts: 3,
            accept_unreplicated_loss: true,
        });
        assert_eq!(policy.min_healthy_peers, RemovalPolicy::default().min_healthy_peers);
        assert!(policy.accept_unknown_parts && policy.accept_unreplicated_loss);
        assert_eq!(policy.accept_lost_parts, 3);
    }
}
