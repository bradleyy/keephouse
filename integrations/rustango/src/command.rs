//! The command `manage clickhouse`, its flags, and how it ends.

use keephouse_app::clap::error::ErrorKind;
use keephouse_app::clap::{ArgMatches, Command, CommandFactory as _};
use keephouse_app::command::{self, is_set, switch};
use keephouse_app::output::in_short;
use keephouse_core::{Error, ExitCode};
use rustango::manage::{ArgSpec, CommandContext, CommandError};
use rustango::migrate::MigrateError;

use crate::{APP, verbs};

rustango::register_command!(
    "clickhouse",
    "Migrate ClickHouse (clickhouse --help)",
    |context: CommandContext, args: Vec<String>| async move {
        let args = Args::read(&args)?;
        verbs::run(context, args).await.map_err(CommandError::from)
    }
);

/// What somebody has typed after `clickhouse`.
#[derive(Debug)]
pub(crate) struct Args {
    pub common: command::Args,
    pub without_rustango: bool,
}

const WITHOUT: &str = "without-rustango";

fn command() -> Command {
    let about = "rustango has never run on a SQL database that has no record of it or cannot be read";
    command::Args::command()
        .bin_name(APP.command)
        .no_binary_name(true)
        .after_help("With tenants there are also --tenant SLUG and --all-tenants.")
        .mut_subcommand("down", |down| down.arg(switch(WITHOUT, about)))
}

impl Args {
    /// # Errors
    /// What is wrong with them, and the help if somebody asked for it: rustango prints that and is content.
    fn read(args: &[String]) -> Result<Self, CommandError> {
        let read = |matches: ArgMatches| {
            Ok(Self { common: command::Args::read(&matches)?, without_rustango: is_set(&matches, WITHOUT) })
        };
        command().try_get_matches_from(args).and_then(read).map_err(|error| match error.kind() {
            ErrorKind::DisplayHelp | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => help(error.to_string()),
            _ => refused(error.to_string().trim_start_matches("error: ").trim_end().to_owned()),
        })
    }
}

/// rustango prints the usage of an [`ArgSpec`] when it finds `--help`, and there is no other way to say so.
fn help(text: String) -> CommandError {
    match ArgSpec::new(text).parse(&["--help".to_owned()]) {
        Err(help) => help.into(),
        Ok(_) => refused("no help".into()),
    }
}

fn refused(why: String) -> CommandError {
    CommandError::from(End { code: ExitCode::Refused, why }.failed())
}

/// How a command ended that did not succeed.
#[derive(Debug)]
pub(crate) struct End {
    pub code: ExitCode,
    pub why: String,
}

impl From<&Error> for End {
    fn from(error: &Error) -> Self {
        Self { code: error.into(), why: in_short(error) }
    }
}

impl End {
    pub fn failed(self) -> Failed {
        let why = APP.cleaned(&self.why);
        // rustango finds the exit code of a program by looking for this error among the sources.
        let class = match self.code {
            // As its own `dbmigrate check --drift` does it.
            ExitCode::Refused | ExitCode::Findings => Some(MigrateError::Validation(why.clone())),
            ExitCode::Locked => Some(MigrateError::LockLost(why.clone())),
            ExitCode::Resumable => Some(MigrateError::Stopped(why.clone())),
            ExitCode::Ok | ExitCode::Failure => None,
        };
        Failed { why, class }
    }
}

/// The error of the command. The text is ours, and the source is there for [`rustango::manage::exit_code`].
#[derive(Debug, thiserror::Error)]
#[error("{why}")]
pub(crate) struct Failed {
    why: String,
    #[source]
    class: Option<MigrateError>,
}

#[cfg(test)]
mod tests {
    use rustango::manage::ArgError;

    use super::*;

    fn read(line: &str) -> Result<Args, CommandError> {
        Args::read(&line.split_whitespace().map(str::to_owned).collect::<Vec<_>>())
    }

    fn is_help(error: &CommandError) -> bool {
        error.downcast_ref::<ArgError>().is_some_and(ArgError::is_help)
    }

    #[test]
    fn our_own_flag_belongs_to_down() {
        assert!(read("down 0001_x --without-rustango").unwrap().without_rustango);
        assert!(!read("--json down 0001_x").unwrap().without_rustango);
    }

    #[test]
    fn what_makes_no_sense_is_refused_with_65() {
        for (line, says) in [
            ("new", "Usage: manage clickhouse new <NAME>"),
            ("apply --without-rustango", "unexpected argument '--without-rustango'"),
            ("settle 0001_x", "<--done|--not-run>"),
            ("migrate", "unrecognized subcommand 'migrate'"),
            ("--json", "Usage: manage clickhouse"),
        ] {
            let error = read(line).unwrap_err();
            assert!(error.to_string().contains(says), "{line}: {error}");
            assert!(!is_help(&error), "{line}");
            assert_eq!(rustango::manage::exit_code(&*error), 65.into(), "{line}");
        }
    }

    #[test]
    fn help_is_no_failure() {
        for (line, says) in [
            ("", "Bring hosts up to date"),
            ("--help", "--all-tenants"),
            ("help", "Bring hosts up to date"),
            ("apply --help", "--leave-behind <HOST>"),
            ("down -h", "--without-rustango"),
        ] {
            let error = read(line).unwrap_err();
            assert!(is_help(&error) && error.to_string().contains(says), "{line}: {error}");
        }
    }

    #[test]
    fn rustango_finds_the_exit_code() {
        for (code, number) in [
            (ExitCode::Failure, 1),
            (ExitCode::Findings, 65),
            (ExitCode::Refused, 65),
            (ExitCode::Locked, 69),
            (ExitCode::Resumable, 75),
        ] {
            let error = CommandError::from(End { code, why: "run `kh migrate apply`".into() }.failed());
            assert_eq!(rustango::manage::exit_code(&*error), number.into(), "{code:?}");
            assert_eq!(error.to_string(), "run `manage clickhouse apply`");
        }
    }
}
