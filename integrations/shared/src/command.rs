//! The verbs of the command and their flags. Each framework reads its command line in its own way.

use std::time::Duration;

use keephouse_migrate::Ruling;
use keephouse_migrate::generate::Answers;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    New,
    Make,
    Plan,
    Apply,
    Down,
    Status,
    Check,
    Repair,
    Settle,
}

use Verb::{Apply, Check, Down, Make, New, Plan, Repair, Settle, Status};

pub struct Definition {
    pub verb: Verb,
    pub name: &'static str,
    /// What comes after it. In brackets if that may be left out.
    pub subject: &'static str,
    pub about: &'static str,
}

impl Definition {
    #[must_use]
    pub fn needs_subject(&self) -> bool {
        !self.subject.is_empty() && !self.subject.starts_with('[')
    }

    /// Those that every integration has.
    pub fn flags(&self) -> impl Iterator<Item = &'static Flag> {
        FLAGS.iter().filter(|flag| flag.verbs.contains(&self.verb))
    }
}

const fn verb(verb: Verb, name: &'static str, subject: &'static str, about: &'static str) -> Definition {
    Definition { verb, name, subject, about }
}

pub const VERBS: &[Definition] = &[
    verb(New, "new", "NAME", "Write an empty migration file to fill in"),
    verb(Make, "make", "[NAME]", "Write the migration that the declared tables need. Works in a database of its own"),
    verb(Plan, "plan", "[MIGRATION]", "Show what `apply` would do and what it costs, up to this one. Changes nothing"),
    verb(Apply, "apply", "[MIGRATION]", "Apply the migrations that are missing, up to this one"),
    verb(Down, "down", "MIGRATION", "Take a migration back, and all that need it"),
    verb(Status, "status", "", "Show which migrations are applied"),
    verb(Check, "check", "", "Compare the servers with the migrations and each other. Changes nothing"),
    verb(Repair, "repair", "", "Bring hosts up to date that missed something, such as a new one"),
    verb(
        Settle,
        "settle",
        "MIGRATION",
        "Say what is true about a step when nobody else can tell. Cleans up after a rebuild that you give up",
    ),
];

pub struct Flag {
    /// Without `--`.
    pub name: &'static str,
    /// What comes after it, or nothing.
    pub value: &'static str,
    pub about: &'static str,
    pub verbs: &'static [Verb],
}

impl Flag {
    /// Whether it may stand there more than once.
    #[must_use]
    pub fn is_repeated(&self) -> bool {
        ["renamed", "dropped", "leave-behind"].contains(&self.name)
    }
}

const fn flag(name: &'static str, value: &'static str, about: &'static str, verbs: &'static [Verb]) -> Flag {
    Flag { name, value, about, verbs }
}

const RUNS: &[Verb] = &[Apply, Down, Repair];
const LOCKS: &[Verb] = &[Apply, Down, Repair, Settle];

const FLAGS: &[Flag] = &[
    flag("check", "", "Write nothing, and fail if a migration is missing", &[Make]),
    flag("schema", "", "Print the declared tables as JSON, and nothing else. Needs no server", &[Make]),
    flag("renamed", "OLD=NEW", "Says that a table or `table.column` has a new name", &[Make]),
    flag("dropped", "NAME", "Says that a table or `table.column` is really gone", &[Make]),
    // Also as `-y`.
    flag("yes", "", "Do not ask", RUNS),
    flag("confirm", "DATABASE", "With --yes, agree to steps that cannot be undone", RUNS),
    flag("plan", "", "Show the plan and stop", RUNS),
    flag("wait", "SECONDS", "How long to wait for another run that is alive [default: 600]", LOCKS),
    flag("leave-behind", "HOST", "Go on without this host, which is down. `repair` brings it up to date", LOCKS),
    flag("step", "NUMBER", "Only this step", &[Settle]),
    flag("done", "", "Every host has its effect", &[Settle]),
    flag("not-run", "", "No host has any of it", &[Settle]),
    flag(
        "json",
        "",
        "Print JSON for scripts, and never ask",
        &[New, Make, Plan, Apply, Down, Status, Check, Repair, Settle],
    ),
];

impl Verb {
    #[must_use]
    pub fn name(self) -> &'static str {
        VERBS.iter().find(|definition| definition.verb == self).map_or("", |definition| definition.name)
    }
}

/// What somebody has typed. The flags of single integrations are not here. A flag that the verb does not have is not set.
#[derive(Debug)]
pub struct Args {
    pub verb: Verb,
    /// The migration, or the name of a new file.
    pub subject: Option<String>,
    pub json: bool,
    pub check: bool,
    pub schema: bool,
    /// What `--renamed` and `--dropped` say.
    pub answers: Answers,
    pub yes: bool,
    pub confirm: Option<String>,
    pub plan: bool,
    pub wait: Option<Duration>,
    pub leave_behind: Vec<String>,
    pub step: Option<usize>,
    pub ruling: Option<Ruling>,
}

impl Args {
    /// `is_set` and `values` say what the framework has found. They are asked only for flags that the verb has.
    ///
    /// # Errors
    /// What is wrong with the command line, in words.
    pub fn read(
        verb: Verb,
        subject: Option<String>,
        is_set: impl Fn(&str) -> bool,
        values: impl Fn(&str) -> Vec<String>,
    ) -> Result<Self, String> {
        let takes = |name: &str| FLAGS.iter().any(|flag| flag.name == name && flag.verbs.contains(&verb));
        let is_set = |name: &str| takes(name) && is_set(name);
        let many = |name: &str| if takes(name) { values(name) } else { Vec::new() };
        let one = |name: &str| {
            let mut all = many(name);
            if all.len() > 1 { Err(format!("--{name} can stand there only once")) } else { Ok(all.pop()) }
        };
        let pair = |text: String| {
            let wrong = || format!("--renamed {text}: write it as OLD=NEW");
            text.split_once('=').map(|(old, new)| (old.to_owned(), new.to_owned())).ok_or_else(wrong)
        };
        let ruling = match (is_set("done"), is_set("not-run")) {
            (true, false) => Some(Ruling::Done),
            (false, true) => Some(Ruling::NotRun),
            _ if verb == Settle => return Err("settle needs either --done or --not-run".into()),
            _ => None,
        };
        Ok(Self {
            verb,
            subject,
            json: is_set("json"),
            check: is_set("check"),
            schema: is_set("schema"),
            answers: Answers {
                renamed: many("renamed").into_iter().map(pair).collect::<Result<_, _>>()?,
                dropped: many("dropped").into_iter().collect(),
            },
            yes: is_set("yes"),
            confirm: one("confirm")?,
            plan: is_set("plan"),
            wait: number(one("wait")?, "wait")?.map(Duration::from_secs),
            leave_behind: many("leave-behind"),
            step: number(one("step")?, "step")?,
            ruling,
        })
    }

    /// Whether this may change something on the servers, and does not only show what it would do.
    #[must_use]
    pub fn runs(&self) -> bool {
        RUNS.contains(&self.verb) && !self.plan
    }
}

fn number<T: std::str::FromStr>(text: Option<String>, flag: &str) -> Result<Option<T>, String> {
    let wrong = |text: &str| format!("--{flag} {text}: that is no number");
    text.map(|text| text.parse().map_err(|_| wrong(&text))).transpose()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// `line` has a verb, its subject if any, and flags as `--name` or `--name=value`.
    pub fn args(line: &str) -> Result<Args, String> {
        let (flags, words): (Vec<&str>, Vec<&str>) = line.split(' ').partition(|word| word.starts_with("--"));
        let verb = VERBS.iter().find(|definition| definition.name == words[0]).unwrap().verb;
        let values = |name: &str| {
            let start = format!("--{name}=");
            flags.iter().filter_map(|flag| flag.strip_prefix(&start)).map(str::to_owned).collect()
        };
        let is_set = |name: &str| flags.contains(&format!("--{name}").as_str());
        Args::read(verb, words.get(1).map(ToString::to_string), is_set, values)
    }

    #[test]
    fn what_was_typed_is_understood() {
        let make = args("make --renamed=a=b --renamed=c=d --dropped=e").unwrap();
        assert_eq!(make.answers.renamed, [("a", "b"), ("c", "d")].map(|(a, b)| (a.into(), b.into())).into());
        assert_eq!(make.answers.dropped, ["e".to_owned()].into());
        let apply = args("apply 0001_x --yes --confirm=shop --wait=5 --leave-behind=a --leave-behind=b").unwrap();
        assert_eq!((apply.subject.as_deref(), apply.confirm.as_deref()), (Some("0001_x"), Some("shop")));
        assert_eq!((apply.wait, apply.leave_behind.len()), (Some(Duration::from_secs(5)), 2));
        assert!(apply.runs() && !args("apply --plan").unwrap().runs() && !args("plan").unwrap().runs());
        assert!(matches!(args("settle 0001_x --step=2 --not-run").unwrap().ruling, Some(Ruling::NotRun)));
        assert!(!args("plan --yes").unwrap().yes, "plan has no such flag");
    }

    #[test]
    fn what_makes_no_sense_is_said() {
        for (line, says) in [
            ("make --renamed=a", "--renamed a: write it as OLD=NEW"),
            ("apply --wait=long", "--wait long: that is no number"),
            ("apply --confirm=a --confirm=b", "--confirm can stand there only once"),
            ("settle 0001_x", "either --done or --not-run"),
            ("settle 0001_x --done --not-run", "either --done or --not-run"),
        ] {
            let error = args(line).unwrap_err();
            assert!(error.contains(says), "{line}: {error}");
        }
    }
}
