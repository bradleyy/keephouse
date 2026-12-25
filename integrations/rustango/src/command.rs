//! The command `manage clickhouse`, its flags, and how it ends.

use keephouse_app::command::{self, Definition, VERBS, Verb};
use keephouse_app::output::in_short;
use keephouse_core::{Error, ExitCode};
use rustango::manage::{ArgError, ArgSpec, CommandContext, CommandError};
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

/// Every flag of a verb, what comes after it, and what it does.
fn flags(definition: &Definition) -> Vec<(&'static str, &'static str, &'static str)> {
    let mut all: Vec<_> = definition.flags().map(|flag| (flag.name, flag.value, flag.about)).collect();
    if definition.verb == Verb::Down {
        let about = "rustango has never run on a SQL database that has no record of it or cannot be read";
        all.insert(0, ("without-rustango", "", about));
    }
    all
}

/// What somebody has typed after `clickhouse`.
#[derive(Debug)]
pub(crate) struct Args {
    pub common: command::Args,
    pub without_rustango: bool,
}

impl Args {
    /// # Errors
    /// What is wrong with them, and the help if somebody asked for it: rustango prints that and is content.
    fn read(args: &[String]) -> Result<Self, CommandError> {
        let is_help = |arg: &String| ["--help", "-h"].contains(&arg.as_str());
        let Some(at) = args.iter().position(|arg| !arg.starts_with('-')).filter(|at| args[*at] != "help") else {
            return Err(match args.iter().find(|arg| !is_help(arg) && !["--json", "help"].contains(&arg.as_str())) {
                Some(flag) => refused(format!("clickhouse {flag}: a verb has to come first, see `clickhouse --help`")),
                None => help(overview()),
            });
        };
        let Some(definition) = VERBS.iter().find(|definition| definition.name == args[at]) else {
            let known = VERBS.iter().map(|definition| definition.name).collect::<Vec<_>>().join(", ");
            return Err(refused(format!("clickhouse has no verb `{}`. There are {known}", args[at])));
        };
        if args.iter().any(is_help) {
            return Err(help(details(definition)));
        }
        let rest: Vec<String> = args[..at].iter().chain(&args[at + 1..]).cloned().collect();
        Self::of(definition, &rest).map_err(refused)
    }

    fn of(definition: &Definition, args: &[String]) -> Result<Self, String> {
        let text = |error: ArgError| error.to_string();
        let mut spec = ArgSpec::new(usage(definition)).positionals(usize::from(!definition.subject.is_empty()));
        for (name, value, _) in flags(definition) {
            let flag = format!("--{name}");
            spec = if value.is_empty() { spec.switch(&flag) } else { spec.option(&flag) };
        }
        if definition.flags().any(|flag| flag.name == "yes") {
            spec = spec.switch("-y");
        }
        let parsed = spec.parse(args).map_err(text)?;
        if definition.needs_subject() {
            parsed.required(0).map_err(text)?;
        }
        // Asking for a flag that is not declared is a panic.
        let is_set = |name: &str| parsed.has(&format!("--{name}")) || name == "yes" && parsed.has("-y");
        let values = |name: &str| parsed.values(&format!("--{name}")).into_iter().map(str::to_owned).collect();
        let subject = parsed.positional(0).map(str::to_owned);
        Ok(Self {
            common: command::Args::read(definition.verb, subject, is_set, values)?,
            without_rustango: definition.verb == Verb::Down && is_set("without-rustango"),
        })
    }
}

fn usage(definition: &Definition) -> String {
    let mut line = format!("clickhouse {}", definition.name);
    if !definition.subject.is_empty() {
        line += &format!(" {}", definition.subject);
    }
    for (name, value, _) in flags(definition) {
        line += &if value.is_empty() { format!(" [--{name}]") } else { format!(" [--{name} {value}]") };
    }
    line
}

fn overview() -> String {
    let mut text = "manage clickhouse VERB   Migrate ClickHouse\n".to_owned();
    for Definition { name, subject, about, .. } in VERBS {
        text += &format!("  {:<20} {about}\n", format!("{name} {subject}"));
    }
    text += "\nEach has --help and --json. With tenants there are also --tenant SLUG and --all-tenants.";
    text
}

fn details(definition: &Definition) -> String {
    let mut text = format!("{}\n\nusage: manage {}\n", definition.about, usage(definition));
    for (name, value, about) in flags(definition) {
        let short = if name == "yes" { ", -y" } else { "" };
        text += &format!("\n  {:<24} {about}", format!("--{name}{short} {value}"));
    }
    text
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
    use std::time::Duration;

    use super::*;

    fn read(line: &str) -> Result<Args, CommandError> {
        Args::read(&line.split_whitespace().map(str::to_owned).collect::<Vec<_>>())
    }

    #[test]
    fn flags_that_belong_together() {
        for line in [
            "new add_events",
            "make",
            "make add_events --renamed a=b --renamed=c=d --dropped e --json",
            "plan 0001_x",
            "apply 0001_x --yes --confirm shop --wait 5 --leave-behind a --leave-behind b",
            "--json apply -y",
            "down 0001_x --plan --without-rustango",
            "settle 0001_x --done",
            "settle 0001_x --step 2 --not-run --leave-behind a",
        ] {
            assert!(read(line).is_ok(), "{line}: {:?}", read(line));
        }
        let answers = read("make --renamed a=b --renamed=c=d --dropped e").unwrap().common.answers;
        assert_eq!(answers.renamed, [("a", "b"), ("c", "d")].map(|(a, b)| (a.into(), b.into())).into());
        assert_eq!(answers.dropped, ["e".to_owned()].into());
        let yes = |line: &str| read(line).unwrap().common.yes;
        assert!(yes("apply -y") && yes("apply --yes") && !yes("apply"));
        assert!(read("--json status").unwrap().common.json);
        assert_eq!(read("apply --wait 5").unwrap().common.wait, Some(Duration::from_secs(5)));
        let without = |line: &str| read(line).unwrap().without_rustango;
        assert!(without("down 0001_x --without-rustango") && !without("down 0001_x") && !without("apply"));
    }

    #[test]
    fn what_makes_no_sense_is_refused_with_65() {
        for (line, says) in [
            ("new", "usage: clickhouse new NAME"),
            ("down", "usage: clickhouse down MIGRATION"),
            ("apply 0001_x 0002_y", "does not take `0002_y`"),
            ("status 0001_x", "does not take `0001_x`"),
            ("plan --yes", "unknown flag `--yes`"),
            ("apply --with-rustango", "unknown flag"),
            ("apply --wait long", "no number"),
            ("apply --confirm", "requires a value"),
            ("apply --confirm a --confirm b", "only once"),
            ("make --renamed a", "OLD=NEW"),
            ("settle 0001_x", "either --done or --not-run"),
            ("settle 0001_x --done --not-run", "either --done or --not-run"),
            ("migrate", "no verb `migrate`"),
            ("--yes", "a verb has to come first"),
        ] {
            let error = read(line).unwrap_err();
            assert!(error.to_string().contains(says), "{line}: {error}");
            assert!(!is_help(&error), "{line}");
            assert_eq!(rustango::manage::exit_code(&*error), 65.into(), "{line}");
        }
    }

    fn is_help(error: &CommandError) -> bool {
        error.downcast_ref::<ArgError>().is_some_and(ArgError::is_help)
    }

    #[test]
    fn help_is_no_failure() {
        for (line, says) in [
            ("", "Bring hosts up to date"),
            ("--help", "Bring hosts up to date"),
            ("help", "Bring hosts up to date"),
            ("apply --help", "--leave-behind HOST"),
            ("down -h", "--without-rustango"),
            ("--help settle", "--not-run"),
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
