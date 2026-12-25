//! Every call that reached the simulated cluster, in order.

use std::fmt;

use keephouse_core::NodeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Topology,
    Launch,
    WaitReady,
    SetTags,
    DetachTraffic,
    AttachTraffic,
    MirrorBlockers,
    Traffic,
    PointName,
    Stop,
    DetachDisk,
    AttachDisk,
    Terminate,
    Run,
    PutFile,
    Query,
    Execute,
    KeeperMembers,
    KeeperStatus,
    KeeperAdd,
    KeeperRemove,
    KeeperLead,
    KeeperGet,
    KeeperCreate,
    KeeperSet,
    KeeperDelete,
}

impl Kind {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Topology => "topology",
            Self::Launch => "launch",
            Self::WaitReady => "wait_ready",
            Self::SetTags => "set_tags",
            Self::DetachTraffic => "detach_traffic",
            Self::AttachTraffic => "attach_traffic",
            Self::Terminate => "terminate",
            Self::Run => "run",
            Self::PutFile => "put_file",
            Self::Query => "query",
            Self::Execute => "execute",
            Self::MirrorBlockers => "mirror_blockers",
            Self::Traffic => "traffic",
            Self::PointName => "point_name",
            Self::Stop => "stop",
            Self::DetachDisk => "detach_disk",
            Self::AttachDisk => "attach_disk",
            Self::KeeperMembers => "keeper_members",
            Self::KeeperStatus => "keeper_status",
            Self::KeeperAdd => "keeper_add",
            Self::KeeperRemove => "keeper_remove",
            Self::KeeperLead => "keeper_lead",
            Self::KeeperGet => "keeper_get",
            Self::KeeperCreate => "keeper_create",
            Self::KeeperSet => "keeper_set",
            Self::KeeperDelete => "keeper_delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The caller has no answer: it is still waiting, gave up waiting, or crashed.
    NoReply,
    Ok,
    Failed(String),
    /// No responder knew the statement or script.
    Unanswered(String),
}

#[derive(Clone, PartialEq, Eq)]
pub struct Call {
    pub kind: Kind,
    /// Name of the node, or `-` for a call about no node in particular.
    pub node: String,
    pub node_id: Option<NodeId>,
    /// The statement as sent, the label of a script, the path of a file, or the new name or tags.
    pub text: String,
    /// The statement with its parameters filled in, or the body of a script. Never printed, also not
    /// in an error, because either may hold a secret.
    pub full: String,
    pub outcome: Outcome,
    /// How many calls had begun when the cluster had done this one. `None` when it did not do it, or
    /// has not finished.
    pub(crate) done_at: Option<usize>,
    /// The caller had to wait for it.
    pub(crate) under_way: bool,
    pub(crate) id: usize,
}

impl Call {
    /// Whether `pattern` is part of `<node> <kind> <text>`, with either the text or the full text.
    #[must_use]
    pub fn matches(&self, pattern: &str) -> bool {
        let head = format!("{} {} ", self.node, self.kind.as_str());
        format!("{head}{}", self.text).contains(pattern) || format!("{head}{}", self.full).contains(pattern)
    }

    /// Whether the call can lose data, a machine or a Keeper member. It judges by the words in a
    /// script, so a script that hides what it does passes.
    #[must_use]
    pub fn is_destructive(&self) -> bool {
        const SQL: [&str; 6] = ["DROP", "TRUNCATE", "DELETE", "REPLACE", "CLEAR", "DETACH"];
        const SHELL: [&str; 7] = ["rm", "mkfs", "wipefs", "dd", "shred", "reconfig remove", "rmr"];
        let upper = self.full.to_uppercase();
        let sql = || SQL.iter().any(|word| contains_word(&upper, word));
        match self.kind {
            Kind::Terminate | Kind::KeeperRemove => true,
            Kind::Execute => sql(),
            Kind::Run => sql() || SHELL.iter().any(|word| contains_word(&self.full, word)),
            _ => false,
        }
    }
}

/// The word stands alone: `rm -r`, `/bin/rm` and `mkfs.ext4`, but not `confirm`, `replace(x, y, z)`.
fn contains_word(text: &str, word: &str) -> bool {
    text.match_indices(word).any(|(at, _)| {
        let after = &text[at + word.len()..];
        !text[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_')
            && (after.is_empty() || after.starts_with(|c: char| c.is_whitespace() || c == '.'))
    })
}

impl fmt::Debug for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

impl fmt::Display for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id = self.node_id.as_ref().map_or_else(String::new, |id| format!(" ({id})"));
        write!(f, "{}{id} {} {}", self.node, self.kind.as_str(), self.text)?;
        match &self.outcome {
            Outcome::Ok => Ok(()),
            Outcome::NoReply => write!(f, "  -> no reply"),
            Outcome::Failed(error) | Outcome::Unanswered(error) => write!(f, "  -> {error}"),
        }
    }
}

/// A copy of the calls made so far. A pattern is any part of `<node> <kind> <text>`, for example
/// `s1r1 terminate` or `execute SYSTEM DROP REPLICA`.
///
/// A call is done when the cluster did what it asked, even if the reply was lost or the caller died
/// before it came. The provider goes on with a traffic switch, a stop or a disk when the caller timed
/// out or died, so such a call is done when that is. Any other call that failed, timed out or was still
/// under way when the caller died is not done, nor is a script that exited with an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Journal(pub Vec<Call>);

impl Journal {
    #[must_use]
    pub fn count(&self, pattern: &str) -> usize {
        self.0.iter().filter(|call| call.matches(pattern)).count()
    }

    /// Of each pattern but the last, a call was done before any call of the next pattern began, even
    /// one that failed. This looks at the first of each only. For a rule about every node, such as
    /// "no node is terminated before its own traffic is detached", use
    /// [`Journal::assert_before_each`].
    ///
    /// # Panics
    /// When a pattern never matches, or the order is different.
    #[track_caller]
    pub fn assert_order(&self, patterns: &[&str]) {
        for pattern in patterns {
            assert!(self.count(pattern) > 0, "no call matches `{pattern}`\n{self}");
        }
        for pair in patterns.windows(2) {
            let first = self.0.iter().position(|call| call.matches(pair[1])).unwrap_or_default();
            assert!(
                self.done_before(first, |call| call.matches(pair[0])),
                "{}\n{self}",
                complaint(pair[0], pair[1], first)
            );
        }
    }

    /// Before each call that matches `later`, a call on the same machine that matches `earlier` was
    /// done.
    ///
    /// # Panics
    /// When one was not, or when nothing matches `later`.
    #[track_caller]
    pub fn assert_before_each(&self, earlier: &str, later: &str) {
        assert!(self.count(later) > 0, "no call matches `{later}`\n{self}");
        for (at, call) in self.0.iter().enumerate().filter(|(_, call)| call.matches(later)) {
            let same = |other: &Call| other.node_id == call.node_id && other.matches(earlier);
            assert!(self.done_before(at, same), "{} on {}\n{self}", complaint(earlier, later, at), call.node);
        }
    }

    /// Whether a call that `fits` was done before the call at this position began.
    fn done_before(&self, at: usize, fits: impl Fn(&Call) -> bool) -> bool {
        self.0.iter().any(|call| call.done_at.is_some_and(|calls| calls <= at) && fits(call))
    }

    /// # Panics
    /// When any call was destructive, whether it succeeded or not.
    #[track_caller]
    pub fn assert_nothing_destructive(&self) {
        if let Some(call) = self.0.iter().find(|call| call.is_destructive()) {
            panic!("destructive call: {call}\n{self}");
        }
    }

    /// Code under test may turn an error into "could not check", which would hide that the test
    /// forgot a responder. This finds those.
    ///
    /// # Panics
    /// When a statement or script had no responder.
    #[track_caller]
    pub fn assert_all_answered(&self) {
        let unanswered: Vec<_> =
            self.0.iter().filter(|c| matches!(c.outcome, Outcome::Unanswered(_))).map(ToString::to_string).collect();
        assert!(unanswered.is_empty(), "calls without a responder:\n{}", unanswered.join("\n"));
    }
}

fn complaint(earlier: &str, later: &str, at: usize) -> String {
    format!("`{earlier}` was not done before `{later}` (call {})", at + 1)
}

/// Prints the last calls only when there are very many.
impl fmt::Display for Journal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let skipped = self.0.len().saturating_sub(200);
        writeln!(f, "calls so far:")?;
        if skipped > 0 {
            writeln!(f, "      ({skipped} earlier calls)")?;
        }
        for (i, call) in self.0.iter().enumerate().skip(skipped) {
            writeln!(f, "{:>4}  {call}", i + 1)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;

    use super::*;

    fn call(node: &str, kind: Kind, full: &str) -> Call {
        Call {
            kind,
            node: node.into(),
            node_id: Some(NodeId::new(node)),
            text: full.into(),
            full: full.into(),
            outcome: Outcome::Ok,
            done_at: None,
            under_way: false,
            id: 0,
        }
    }

    /// Each call with the number of calls that had begun when it was done.
    fn journal(calls: &[(&str, Kind, Option<usize>)]) -> Journal {
        Journal(calls.iter().map(|(node, kind, done_at)| Call { done_at: *done_at, ..call(node, *kind, "") }).collect())
    }

    #[test]
    fn order_counts_only_what_was_done() {
        use Kind::{DetachTraffic, Launch, Terminate};
        let holds = |calls: &[(&str, Kind, Option<usize>)], patterns: &[&str]| {
            let journal = journal(calls);
            catch_unwind(|| journal.assert_order(patterns)).is_ok()
        };
        let both = ["detach_traffic", "terminate"];
        assert!(holds(&[("a", DetachTraffic, Some(1)), ("a", Terminate, Some(2))], &both));
        assert!(holds(&[("a", DetachTraffic, Some(1)), ("a", Terminate, None)], &both), "the last may fail");
        assert!(!holds(&[("a", Terminate, Some(1)), ("a", DetachTraffic, Some(2))], &both), "the other way round");
        assert!(!holds(&[("a", DetachTraffic, None), ("a", Terminate, Some(2))], &both), "it failed");
        assert!(!holds(&[("a", DetachTraffic, Some(2)), ("a", Terminate, Some(2))], &both), "it was still under way");
        assert!(
            holds(&[("a", DetachTraffic, None), ("a", DetachTraffic, Some(2)), ("a", Terminate, Some(3))], &both),
            "the second try worked"
        );
        assert!(
            !holds(&[("a", Terminate, None), ("a", DetachTraffic, Some(2)), ("a", Terminate, Some(3))], &both),
            "a first try, though it failed, came too early"
        );
        assert!(!holds(&[("a", DetachTraffic, Some(1))], &both), "never happened");
        assert!(!holds(&[("a", DetachTraffic, Some(1))], &["terminate"]), "never happened");
        let three = [("a", Launch, Some(1)), ("a", DetachTraffic, Some(2)), ("a", Terminate, Some(3))];
        assert!(holds(&three, &["launch", "detach_traffic", "terminate"]));
        assert!(!holds(&three, &["detach_traffic", "launch", "terminate"]));
    }

    #[test]
    fn each_node_needs_its_own_earlier_call() {
        use Kind::{DetachTraffic, Terminate};
        let holds = |calls: &[(&str, Kind, Option<usize>)]| {
            let journal = journal(calls);
            catch_unwind(|| journal.assert_before_each("detach_traffic", "terminate")).is_ok()
        };
        let first = [("a", DetachTraffic, Some(1)), ("a", Terminate, Some(2))];
        assert!(holds(&first));
        assert!(holds(&[&first[..], &[("b", DetachTraffic, Some(3)), ("b", Terminate, Some(4))]].concat()));
        assert!(!holds(&[&first[..], &[("b", Terminate, Some(3))]].concat()), "only `a` was detached");
        assert!(!holds(&[&first[..], &[("b", DetachTraffic, None), ("b", Terminate, Some(4))]].concat()));
        assert!(!holds(&[&first[..], &[("b", Terminate, Some(3)), ("b", DetachTraffic, Some(4))]].concat()));
        assert!(!holds(&first[..1]), "nothing was terminated, so the test shows nothing");
    }

    #[test]
    fn a_very_long_journal_prints_its_end() {
        let calls = (0..205).map(|i| call("a", Kind::Query, &format!("SELECT {i}"))).collect();
        let printed = Journal(calls).to_string();
        assert!(printed.contains("(5 earlier calls)") && printed.contains(" 205  a (a) query SELECT 204"), "{printed}");
        assert!(!printed.contains("SELECT 4\n") && printed.contains("SELECT 5\n"), "{printed}");
    }

    #[test]
    fn destructive_calls_are_recognised() {
        for (kind, text) in [
            (Kind::Terminate, "i-1"),
            (Kind::KeeperRemove, "3"),
            (Kind::Execute, "SYSTEM DROP REPLICA 'x'"),
            (Kind::Execute, "alter table t drop column c"),
            (Kind::Execute, "ALTER TABLE t DELETE WHERE 1"),
            (Kind::Execute, "ALTER TABLE t CLEAR COLUMN c IN PARTITION 1"),
            (Kind::Execute, "ALTER TABLE t DETACH PARTITION 1"),
            (Kind::Execute, "TRUNCATE TABLE t"),
            (Kind::Execute, "CREATE OR REPLACE TABLE t (a Int8) ENGINE = Memory"),
            (Kind::Run, "set -e\nrm -rf /var/lib/clickhouse"),
            (Kind::Run, "/bin/rm\t/x"),
            (Kind::Run, "mkfs.xfs /dev/nvme1n1"),
            (Kind::Run, "mkfs -t ext4 /dev/nvme1n1"),
            (Kind::Run, "wipefs -a /dev/nvme1n1"),
            (Kind::Run, "dd if=/dev/zero of=/dev/nvme1n1"),
            (Kind::Run, "shred /x"),
            (Kind::Run, "find /x -delete"),
            (Kind::Run, "truncate -s 0 /x"),
            (Kind::Run, "clickhouse-client -q 'DROP TABLE t'"),
            (Kind::Run, "clickhouse-keeper-client -q 'reconfig remove 3'"),
            (Kind::Run, "clickhouse-keeper-client -q 'rmr /x'"),
        ] {
            assert!(call("a", kind, text).is_destructive(), "{text}");
        }
        for (kind, text) in [
            (Kind::Query, "SELECT 'DROP TABLE t'"),
            (Kind::Execute, "SYSTEM SYNC REPLICA a.b"),
            (Kind::Execute, "INSERT INTO t SELECT replace(a, 'x', 'y'), dropped FROM s"),
            (Kind::Run, "systemctl restart clickhouse-server"),
            (Kind::Run, "echo confirm it"),
            (Kind::DetachTraffic, ""),
        ] {
            assert!(!call("a", kind, text).is_destructive(), "{text}");
        }
    }
}
