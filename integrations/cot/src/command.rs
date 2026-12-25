//! The command `clickhouse` and its flags.

use async_trait::async_trait;
use cot::Bootstrapper;
use cot::cli::CliTask;
use cot::cli::clap::{ArgMatches, Command, CommandFactory as _};
use cot::project::WithConfig;
use keephouse_app::command::{self, is_set, switch};
use keephouse_core::ExitCode;

use crate::verbs;

/// The command `clickhouse`, for [`Project::register_tasks`](cot::Project::register_tasks).
#[must_use]
pub fn commands() -> Commands {
    Commands(())
}

/// Made by [`commands`].
#[derive(Debug)]
pub struct Commands(());

/// What somebody has typed after `clickhouse`.
#[derive(Debug)]
pub(crate) struct Args {
    pub common: command::Args,
    pub with_cot: bool,
    pub without_cot: bool,
}

const WITH: &str = "with-cot";
const WITHOUT: &str = "without-cot";

impl Args {
    fn read(matches: &ArgMatches) -> Result<Self, cot::cli::clap::Error> {
        let (with_cot, without_cot) = (is_set(matches, WITH), is_set(matches, WITHOUT));
        Ok(Self { common: command::Args::read(matches)?, with_cot, without_cot })
    }
}

#[async_trait(?Send)]
impl CliTask for Commands {
    fn subcommand(&self) -> Command {
        let with = switch(WITH, "Together with the migrations of the SQL database, in the right order")
            .conflicts_with("migration");
        let without = switch(WITHOUT, "Cot has never run on the SQL database, which has no record of it");
        command::Args::command()
            .mut_subcommand("plan", |plan| plan.arg(with.clone()))
            .mut_subcommand("apply", |apply| apply.arg(with))
            .mut_subcommand("down", |down| down.arg(without))
    }

    /// Ends the process if it fails, because Cot has no exit code but 101, from a panic.
    async fn execute(&mut self, matches: &ArgMatches, bootstrapper: Bootstrapper<WithConfig>) -> cot::Result<()> {
        // What clap finds by itself ends the process in the same way, before anybody asks us.
        let args = Args::read(matches).unwrap_or_else(|error| error.exit());
        match verbs::run(args, bootstrapper).await {
            ExitCode::Ok => Ok(()),
            code => std::process::exit(code as i32),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(line: &str) -> Result<Args, cot::cli::clap::Error> {
        let line = std::iter::once("clickhouse").chain(line.split(' '));
        Args::read(&commands().subcommand().try_get_matches_from(line)?)
    }

    #[test]
    fn the_definition_is_sound() {
        commands().subcommand().debug_assert();
    }

    #[test]
    fn our_own_flags_belong_to_their_verbs() {
        for line in ["plan --with-cot", "apply --with-cot --yes"] {
            assert!(read(line).is_ok_and(|args| args.with_cot && !args.without_cot), "{line}");
        }
        assert!(read("down 0001_x --without-cot").is_ok_and(|args| args.without_cot));
        assert!(read("apply 0001_x").is_ok_and(|args| !args.with_cot));
        for line in ["apply 0001_x --with-cot", "status --with-cot", "apply --without-cot", "settle 0001_x"] {
            assert_eq!(read(line).unwrap_err().exit_code(), 2, "clap's own code: {line}");
        }
    }
}
