//! What a comparison found and a repair did. Like the rest of the JSON form, described by its fields.

use std::fmt;

use jiff::Timestamp;
use keephouse_core::check::{Finding, Severity};
use serde::{Deserialize, Serialize};

use crate::ledger::StepId;
use crate::report::Unchecked;

/// How the hosts differ from what the ledger says and from each other. Making it changes nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Comparison {
    pub format: u32,
    /// `None` for a single server.
    pub cluster: Option<String>,
    pub database: String,
    /// `host:port` of every host that was compared.
    pub compared: Vec<String>,
    pub gaps: Vec<Gap>,
    /// Hosts that could not be compared, or not completely. They may lack anything.
    pub outstanding: Vec<Outstanding>,
}

/// One way in which one host is not as it should be.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gap {
    /// `host:port`.
    pub host: String,
    /// `database.name`, or the name of a database, a function or a step.
    pub object: String,
    pub what: What,
    pub cause: Cause,
    /// Both in words.
    pub message: String,
    pub remedy: Remedy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum What {
    Missing,
    /// A migration dropped it, and it is there.
    LeftOver,
    /// It has the name that it had before a RENAME or an EXCHANGE.
    Moved,
    Differs,
    /// Every host has it alike, and not as the migrations left it.
    Drifted,
    /// The hosts of one shard do not replicate it to each other.
    Split,
    /// Rows that other hosts have. The table does not replicate, so nothing brings them.
    Rows,
    /// A step that the host may lack, and nobody can see that there: a GRANT, or an ALTER after which the
    /// definition is as it was before.
    Unseen,
    /// No migration made it, and not every host has it.
    Unmanaged,
}

/// Why, as far as anybody knows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cause", rename_all = "kebab-case")]
pub enum Cause {
    /// The host was away for longer than a statement stays in the queue of ON CLUSTER, or the
    /// statement failed there.
    Missed {
        steps: Vec<StepId>,
        /// The server's error, if it left one.
        error: Option<String>,
    },
    /// The host had taken part in migrations, and has nothing left from that time.
    Replaced,
    /// The host joined after the migrations had run.
    Joined,
    /// Somebody changed it, on this host or on one that replicates to it.
    ByHand {
        host: String,
        user: String,
        at: Timestamp,
    },
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "remedy", rename_all = "kebab-case")]
pub enum Remedy {
    /// `kh migrate repair` does this.
    Repair {
        /// The statements, or the name of a step whose text may hold a secret.
        statements: Vec<String>,
        /// Data is gone afterwards.
        destroys: bool,
    },
    /// keephouse leaves this to a person.
    Person { advice: String },
}

/// A host that a later run has to look at again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outstanding {
    pub host: String,
    pub reason: String,
    /// When a repair first could not finish with it. `None` before that is in the ledger.
    pub since: Option<Timestamp>,
    /// The host answers and still works on a table, so this ends by itself.
    #[serde(default)]
    pub busy: bool,
}

/// What a repair did, and what is left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub done: Vec<Done>,
    /// The hosts afterwards.
    pub now: Comparison,
}

/// A statement that ran without an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub host: String,
    pub statement: String,
}

impl Comparison {
    /// Every host was compared, and all have what the migrations gave them.
    #[must_use]
    pub fn is_level(&self) -> bool {
        self.gaps.is_empty() && self.outstanding.is_empty()
    }

    /// What [`repair`](super::CatchUp::repair) would work on.
    pub fn repairs(&self) -> impl Iterator<Item = &Gap> {
        self.gaps.iter().filter(|gap| matches!(gap.remedy, Remedy::Repair { .. }))
    }

    /// The gaps in the form of all checks.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        self.gaps.iter().map(Gap::finding).collect()
    }

    /// The hosts that nobody can vouch for, in the form of all checks.
    #[must_use]
    pub fn unchecked(&self) -> Vec<Unchecked> {
        let unchecked = |o: &Outstanding| Unchecked { subject: o.host.clone(), reason: o.reason.clone() };
        self.outstanding.iter().map(unchecked).collect()
    }
}

impl Gap {
    fn finding(&self) -> Finding {
        let (check, severity) = match self.what {
            What::Missing => ("host-lacks-object", Severity::Critical),
            What::LeftOver => ("dropped-object-left", Severity::Warning),
            What::Moved => ("not-renamed", Severity::Critical),
            What::Differs => ("host-differs", Severity::Critical),
            What::Drifted => ("changed-by-hand", Severity::Warning),
            What::Split => ("split-replica", Severity::Critical),
            What::Rows => ("rows-not-replicated", Severity::Warning),
            What::Unseen => ("step-not-seen", Severity::Warning),
            What::Unmanaged => ("not-from-migration", Severity::Info),
        };
        let (evidence, fix) = match &self.remedy {
            Remedy::Repair { statements, .. } => (statements.clone(), "Run `kh migrate repair`".to_owned()),
            Remedy::Person { advice } => (Vec::new(), advice.clone()),
        };
        Finding {
            check: format!("migrations/{check}"),
            severity,
            subject: format!("{} on {}", self.object, self.host),
            message: self.message.clone(),
            evidence,
            fix: Some(fix),
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missed { steps, error } => {
                let mut names = steps.iter().take(4).map(ToString::to_string).collect::<Vec<_>>().join("; ");
                if steps.len() > 4 {
                    names = format!("{names} and {} more", steps.len() - 4);
                }
                match error {
                    Some(error) => write!(f, "this failed there: {names}: {error}"),
                    None => write!(f, "the host was away and missed this: {names}"),
                }
            }
            Self::Replaced => f.write_str("the host was replaced, or its disk was emptied"),
            Self::Joined => f.write_str("the host joined after the migrations had run"),
            Self::ByHand { host, user, at } => {
                let who = if user.is_empty() { "somebody, with ON CLUSTER," } else { user };
                write!(f, "{who} changed it on {host} at {at}, and not with a migration")
            }
            Self::Unknown => f.write_str("nothing on record says why"),
        }
    }
}

/// The plan, for whoever has to agree to it.
impl fmt::Display for Comparison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_level() {
            return writeln!(
                f,
                "Every host has what the migrations gave it, and nothing on record says that somebody changed it."
            );
        }
        let mut host = "";
        for gap in &self.gaps {
            if gap.host != host {
                host = &gap.host;
                writeln!(f, "{host}")?;
            }
            writeln!(f, "  {}", gap.message)?;
            match &gap.remedy {
                Remedy::Repair { statements, destroys } => {
                    for statement in statements {
                        writeln!(f, "    repair: {}", statement.replace('\n', "\n      "))?;
                    }
                    if *destroys {
                        writeln!(f, "    This deletes data for good.")?;
                    }
                }
                Remedy::Person { advice } => writeln!(f, "    by hand: {advice}")?,
            }
        }
        for host in &self.outstanding {
            writeln!(f, "{} is not known to be up to date: {}", host.host, host.reason)?;
        }
        Ok(())
    }
}
