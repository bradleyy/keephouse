//! The command `clickhouse` and its flags.

use async_trait::async_trait;
use cot::Bootstrapper;
use cot::cli::CliTask;
use cot::cli::clap::error::ErrorKind;
use cot::cli::clap::{Arg, ArgAction, ArgMatches, Command};
use cot::project::WithConfig;
use keephouse_app::command::{self, Definition, VERBS, Verb};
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

fn switch(name: &'static str, about: &'static str) -> Arg {
    Arg::new(name).long(name).action(ArgAction::SetTrue).help(about)
}

fn subcommand(definition: &Definition) -> Command {
    let mut command = Command::new(definition.name).about(definition.about);
    if !definition.subject.is_empty() {
        let name = definition.subject.trim_matches(['[', ']']);
        command = command.arg(Arg::new("subject").value_name(name).required(definition.needs_subject()));
    }
    command = match definition.verb {
        Verb::Plan | Verb::Apply => command.arg(
            switch(WITH, "Together with the migrations of the SQL database, in the right order")
                .conflicts_with("subject"),
        ),
        Verb::Down => command.arg(switch(WITHOUT, "Cot has never run on the SQL database, which has no record of it")),
        _ => command,
    };
    let flags = definition.flags().filter(|flag| flag.name != "json").map(|flag| {
        let arg = if flag.value.is_empty() {
            switch(flag.name, flag.about)
        } else {
            let action = if flag.is_repeated() { ArgAction::Append } else { ArgAction::Set };
            Arg::new(flag.name).long(flag.name).value_name(flag.value).action(action).help(flag.about)
        };
        if flag.name == "yes" { arg.short('y') } else { arg }
    });
    command.args(flags)
}

impl Args {
    /// # Errors
    /// What is wrong with them, as clap says it.
    fn read(matches: &ArgMatches) -> Result<Option<Self>, cot::cli::clap::Error> {
        let Some((name, matches)) = matches.subcommand() else { return Ok(None) };
        let Some(definition) = VERBS.iter().find(|definition| definition.name == name) else { return Ok(None) };
        // Asking for a flag that the verb does not have is a panic.
        let is_set = |name: &str| matches.get_flag(name);
        let values = |name: &str| matches.get_many::<String>(name).into_iter().flatten().cloned().collect();
        let subject = matches.try_get_one::<String>("subject").ok().flatten().cloned();
        let wrong = |why| Commands(()).subcommand().error(ErrorKind::ValueValidation, why);
        Ok(Some(Self {
            common: command::Args::read(definition.verb, subject, is_set, values).map_err(wrong)?,
            with_cot: matches!(definition.verb, Verb::Plan | Verb::Apply) && is_set(WITH),
            without_cot: definition.verb == Verb::Down && is_set(WITHOUT),
        }))
    }
}

#[async_trait(?Send)]
impl CliTask for Commands {
    fn subcommand(&self) -> Command {
        Command::new("clickhouse")
            .about("Migrate ClickHouse")
            .subcommand_required(true)
            .arg_required_else_help(true)
            .arg(switch("json", "Print JSON for scripts, and never ask").global(true))
            .subcommands(VERBS.iter().map(subcommand))
    }

    /// Ends the process if it fails, because Cot has no exit code but 101, from a panic.
    async fn execute(&mut self, matches: &ArgMatches, bootstrapper: Bootstrapper<WithConfig>) -> cot::Result<()> {
        // What clap finds by itself ends the process in the same way, before anybody asks us.
        let Some(args) = Args::read(matches).unwrap_or_else(|error| error.exit()) else { return Ok(()) };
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
        Args::read(&commands().subcommand().try_get_matches_from(line)?).map(Option::unwrap)
    }

    #[test]
    fn the_definition_is_sound() {
        commands().subcommand().debug_assert();
    }

    #[test]
    fn flags_that_belong_together() {
        for line in [
            "new add_events",
            "make",
            "make add_events --renamed a=b --renamed c=d --dropped e --json",
            "plan --with-cot",
            "apply 0001_x --yes --confirm shop --wait 5 --leave-behind a --leave-behind b",
            "--json apply",
            "down 0001_x --plan",
            "down 0001_x --without-cot",
            "status",
            "check",
            "repair -y",
            "settle 0001_x --done",
            "settle 0001_x --step 2 --not-run",
        ] {
            assert!(read(line).is_ok(), "{line}: {:?}", read(line));
        }
        let args = read("apply 0001_x -y --wait 5").unwrap();
        assert_eq!((args.common.subject.as_deref(), args.common.yes, args.with_cot), (Some("0001_x"), true, false));
        assert!(read("--json plan --with-cot").is_ok_and(|args| args.common.json && args.with_cot));
        assert!(read("down 0001_x --without-cot").unwrap().without_cot);
        assert_eq!(read("make --renamed a=b --renamed c=d").unwrap().common.answers.renamed.len(), 2);
    }

    #[test]
    fn what_makes_no_sense_is_refused_with_2_like_all_that_clap_finds() {
        for line in [
            "new",
            "down",
            "plan --yes",
            "apply 0001_x --with-cot",
            "apply --wait long",
            "apply --confirm a --confirm b",
            "make --renamed a",
            "settle 0001_x",
            "settle 0001_x --done --not-run",
        ] {
            assert_eq!(read(line).unwrap_err().exit_code(), 2, "{line}");
        }
    }
}
