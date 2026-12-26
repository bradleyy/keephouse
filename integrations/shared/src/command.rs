//! The command `clickhouse`: its verbs and their flags. What only one framework has, that one adds.

use std::time::Duration;

use clap::{Arg, ArgAction, ArgGroup, ArgMatches, FromArgMatches as _, Parser, Subcommand};

/// Migrate ClickHouse
#[derive(Debug, Parser)]
#[command(name = "clickhouse")]
pub struct Args {
    /// Of the verb.
    #[arg(skip)]
    pub name: String,
    #[command(subcommand)]
    pub verb: Verb,
    /// Print JSON for scripts, and never ask
    #[arg(long, global = true)]
    pub json: bool,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Verb {
    /// Write an empty migration file to fill in
    New { name: String },
    /// Write the migration that the declared tables need. Works in a database of its own
    Make(Make),
    /// Show what `apply` would do and what it costs, up to this one. Changes nothing
    Plan { migration: Option<String> },
    /// Apply the migrations that are missing, up to this one
    Apply {
        migration: Option<String>,
        #[command(flatten)]
        run: Running,
    },
    /// Take a migration back, and all that need it
    Down {
        migration: String,
        #[command(flatten)]
        run: Running,
    },
    /// Show which migrations are applied
    Status,
    /// Compare the servers with the migrations and each other. Changes nothing
    Check,
    /// Bring hosts up to date that missed something, such as a new one
    Repair {
        #[command(flatten)]
        run: Running,
    },
    /// Say what is true about a step when nobody else can tell. Cleans up after a rebuild that you give up
    #[command(group = ArgGroup::new("ruling").args(["done", "not_run"]).required(true))]
    Settle {
        migration: String,
        /// Only this step
        #[arg(long, value_name = "NUMBER")]
        step: Option<usize>,
        /// Every host has its effect
        #[arg(long)]
        done: bool,
        /// No host has any of it
        #[arg(long)]
        not_run: bool,
        #[command(flatten)]
        patience: Patience,
    },
}

#[derive(Debug, Clone, clap::Args)]
pub struct Make {
    pub name: Option<String>,
    /// Write nothing, and fail if a migration is missing
    #[arg(long)]
    pub check: bool,
    /// Print the declared tables as JSON, and nothing else. Needs no server
    #[arg(long)]
    pub schema: bool,
    /// Says that a table or `table.column` has a new name. Repeat it for more
    #[arg(long, value_name = "OLD=NEW", value_parser = pair)]
    pub renamed: Vec<(String, String)>,
    /// Says that a table or `table.column` is really gone. Repeat it for more
    #[arg(long, value_name = "NAME")]
    pub dropped: Vec<String>,
}

#[derive(Debug, Clone, clap::Args)]
pub struct Running {
    /// Do not ask
    #[arg(long, short)]
    pub yes: bool,
    /// With --yes, agree to steps that cannot be undone
    #[arg(long, value_name = "DATABASE")]
    pub confirm: Option<String>,
    /// Show the plan and stop
    #[arg(long)]
    pub plan: bool,
    #[command(flatten)]
    pub patience: Patience,
}

#[derive(Debug, Clone, clap::Args)]
pub struct Patience {
    /// How long to wait for another run that is alive [default: 600]
    #[arg(long, value_name = "SECONDS", value_parser = seconds)]
    pub wait: Option<Duration>,
    /// Go on without this host, which is down. `repair` brings it up to date. Repeat it for more
    #[arg(long, value_name = "HOST")]
    pub leave_behind: Vec<String>,
}

fn pair(text: &str) -> Result<(String, String), &'static str> {
    text.split_once('=').map(|(old, new)| (old.to_owned(), new.to_owned())).ok_or("write it as OLD=NEW")
}

fn seconds(text: &str) -> Result<Duration, std::num::ParseIntError> {
    text.parse().map(Duration::from_secs)
}

impl Args {
    /// # Errors
    /// What is wrong with the command line.
    pub fn read(matches: &ArgMatches) -> Result<Self, clap::Error> {
        let name = matches.subcommand_name().unwrap_or_default().to_owned();
        Ok(Self { name, ..Self::from_arg_matches(matches)? })
    }

    /// Whether this may change something on the servers, and does not only show what it would do.
    #[must_use]
    pub fn runs(&self) -> bool {
        self.verb.running().is_some_and(|run| !run.plan)
    }
}

impl Verb {
    #[must_use]
    pub fn running(&self) -> Option<&Running> {
        match self {
            Self::Apply { run, .. } | Self::Down { run, .. } | Self::Repair { run } => Some(run),
            _ => None,
        }
    }

    #[must_use]
    pub fn patience(&self) -> Option<&Patience> {
        match self {
            Self::Settle { patience, .. } => Some(patience),
            _ => self.running().map(|run| &run.patience),
        }
    }
}

/// A flag that only one framework has.
#[must_use]
pub fn switch(name: &'static str, about: &'static str) -> Arg {
    Arg::new(name).long(name).action(ArgAction::SetTrue).help(about)
}

/// Whether the verb has a [`switch`], and it is there.
#[must_use]
pub fn is_set(matches: &ArgMatches, name: &str) -> bool {
    matches.subcommand().is_some_and(|(_, verb)| matches!(verb.try_get_one(name), Ok(Some(true))))
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory as _;

    use super::*;

    fn read(line: &str) -> Result<Args, clap::Error> {
        Args::read(&Args::command().no_binary_name(true).try_get_matches_from(line.split_whitespace())?)
    }

    #[test]
    fn what_was_typed_is_understood() {
        for line in [
            "new add_events",
            "make",
            "make add_events --check --json",
            "make --schema",
            "plan 0001_x",
            "--json apply",
            "down 0001_x --plan",
            "status",
            "check",
            "repair -y --leave-behind a",
            "settle 0001_x --done",
        ] {
            let args = read(line).unwrap_or_else(|error| panic!("{line}: {error}"));
            assert_eq!(
                (args.name.as_str(), args.json),
                (line.split(' ').find(|w| *w != "--json").unwrap(), line.contains("--json"))
            );
            assert_eq!(args.runs(), line.contains("apply") || line.contains("repair"), "{line}");
        }
        let Verb::Make(make) = read("make --renamed a=b --renamed=c=d --dropped e").unwrap().verb else { panic!() };
        assert_eq!(make.renamed, [("a", "b"), ("c", "d")].map(|(a, b)| (a.into(), b.into())));
        assert_eq!(make.dropped, ["e"]);
        let apply = read("apply 0001_x --yes --confirm shop --wait 5 --leave-behind a --leave-behind b").unwrap().verb;
        let (run, patience) = (apply.running().unwrap(), apply.patience().unwrap());
        assert_eq!((run.yes, run.confirm.as_deref()), (true, Some("shop")));
        assert_eq!((patience.wait, patience.leave_behind.len()), (Some(Duration::from_secs(5)), 2));
        let settle = read("settle 0001_x --step 2 --not-run --wait 0").unwrap().verb;
        assert_eq!(settle.patience().unwrap().wait, Some(Duration::ZERO));
        assert!(matches!(settle, Verb::Settle { step: Some(2), done: false, .. }));
    }

    #[test]
    fn what_makes_no_sense_is_said() {
        for (line, says) in [
            ("new", "<NAME>"),
            ("down", "<MIGRATION>"),
            ("status 0001_x", "unexpected argument '0001_x'"),
            ("plan --yes", "unexpected argument '--yes'"),
            ("make --renamed a", "write it as OLD=NEW"),
            ("apply --wait long", "invalid value 'long'"),
            ("apply --confirm a --confirm b", "cannot be used multiple times"),
            ("settle 0001_x", "<--done|--not-run>"),
            ("settle 0001_x --done --not-run", "cannot be used with"),
        ] {
            let error = read(line).unwrap_err().to_string();
            assert!(error.contains(says), "{line}: {error}");
        }
    }
}
