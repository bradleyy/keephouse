//! Running `node.sh` on a node and reading what it says.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::{Error, Node, Result};

use crate::error::KeeperError;
use crate::parse::NOT_SERVING;

const PRELUDE: &str = include_str!("node.sh");

/// How long a node may take for one script. The commands in it give up earlier. A lock that lives for a
/// minute has to be renewed through the next node when the first one hangs.
const LIMIT: Duration = Duration::from_secs(25);

/// Quote for bash.
pub fn sh(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// Quote for keeper-client. Every version since 26.3 reads the same text back.
pub fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\\', r"\\").replace('\'', r"\'").replace('\0', r"\0"))
}

/// What the script found out, by name.
#[derive(Debug)]
pub struct Answers {
    node: String,
    doing: String,
    values: BTreeMap<String, Vec<u8>>,
}

/// What one command printed.
#[derive(Debug)]
pub struct Reply<'a> {
    pub status: i32,
    pub out: &'a str,
    pub err: &'a str,
}

impl Reply<'_> {
    /// `timeout` ended the command. busybox reports the signal, coreutils 124.
    pub fn timed_out(&self) -> bool {
        matches!(self.status, 124 | 137 | 143)
    }

    pub fn refused_connection(&self) -> bool {
        self.status != 0 && (self.err.contains("Connection refused") || self.err.contains("errno=111"))
    }

    /// Why a connection failed, in one line.
    pub fn no_connection(&self) -> String {
        if self.timed_out() {
            return "no answer within 5 seconds".into();
        }
        let line = self.err.lines().rfind(|line| !line.trim().is_empty()).unwrap_or("no message");
        last_part(line)
    }

    /// Why bash found no address for a host. It says that first, and then calls its own path for the
    /// connection an `Invalid argument`.
    pub fn unknown_host(&self) -> Option<String> {
        let mut lines = self.err.lines().filter(|line| !line.trim().is_empty());
        let first = lines.next()?;
        lines.next_back()?.ends_with(": Invalid argument").then(|| last_part(first))
    }

    /// The role in an answer to `mntr`, or `None` while this Keeper waits for a leader.
    pub fn role(&self) -> Result<Option<&str>, String> {
        if self.refused_connection() || self.out.trim() == NOT_SERVING {
            return Ok(None);
        }
        if self.status != 0 {
            return Err(format!("its client port: {}", self.no_connection()));
        }
        let role = self.out.lines().find_map(|line| line.strip_prefix("zk_server_state\t"));
        role.map(Some)
            .ok_or_else(|| "`mntr` gives no role. Add it to four_letter_word_white_list and restart it".into())
    }
}

/// bash puts its own name, the line number and the path in front of a message.
fn last_part(line: &str) -> String {
    line.rsplit(": ").next().unwrap_or(line).chars().take(200).collect()
}

/// Run `actions`, which use the functions of `node.sh`. `doing` completes "could not ...".
pub async fn run(exec: &dyn NodeExec, node: &Node, doing: impl Into<String>, actions: &str) -> Result<Answers> {
    let doing = doing.into();
    let script = Script::new(format!("Keeper: {doing}"), format!("{PRELUDE}\n{actions}\nfinish\n")).with_timeout(LIMIT);
    let mut answers = Answers { node: node.name.clone(), doing, values: BTreeMap::new() };
    // A provider may wait longer than the script may run, for example until the command arrives.
    let Ok(output) = tokio::time::timeout(LIMIT, exec.run(node, &script)).await else {
        return Err(answers.unknown(format!("the node did not answer within {} seconds", LIMIT.as_secs())));
    };
    let output = output?;
    if output.truncated {
        return Err(answers.unknown("the answer was cut short"));
    }
    if !output.success() {
        let line = output.stderr.lines().next().unwrap_or("no message");
        return Err(answers.unknown(format!("the script ended with status {}: {line}", output.status)));
    }
    for line in output.stdout.lines().filter(|line| !line.is_empty()) {
        let parsed = line.split_once(' ').and_then(|(name, value)| Some((name, hex::decode(value.trim_end()).ok()?)));
        let Some((name, value)) = parsed else { return Err(answers.unknown("the script printed something else")) };
        answers.values.insert(name.into(), value);
    }
    if !answers.values.contains_key("end") {
        return Err(answers.unknown("the script did not finish"));
    }
    if answers.values.contains_key("problem") {
        return Err(answers.unreachable(answers.text("problem")?));
    }
    Ok(answers)
}

impl Answers {
    pub fn unreachable(&self, why: impl Into<String>) -> Error {
        KeeperError::Unreachable { node: self.node.clone(), doing: self.doing.clone(), why: why.into() }.into()
    }

    pub fn refused(&self, why: impl Into<String>) -> Error {
        KeeperError::Refused { node: self.node.clone(), doing: self.doing.clone(), why: why.into() }.into()
    }

    pub fn unknown(&self, why: impl Into<String>) -> Error {
        KeeperError::Unknown { node: self.node.clone(), doing: self.doing.clone(), why: why.into() }.into()
    }

    pub fn text(&self, name: &str) -> Result<&str> {
        let value =
            self.values.get(name).ok_or_else(|| self.unknown(format!("the script said nothing about {name}")))?;
        std::str::from_utf8(value).map_err(|_| self.unknown(format!("{name} is not text")))
    }

    /// Something the script says only when there is something to say.
    pub fn mentioned(&self, name: &str) -> Option<String> {
        self.values.get(name).map(|value| String::from_utf8_lossy(value).into_owned())
    }

    pub fn reply(&self, name: &str) -> Result<Reply<'_>> {
        let status = self.text(&format!("{name}.status"))?;
        Ok(Reply {
            status: status.parse().map_err(|_| self.unknown("the exit status is not a number"))?,
            out: self.text(&format!("{name}.out"))?,
            err: self.text(&format!("{name}.err"))?,
        })
    }

    /// The answer to a four-letter command, sent under its own name.
    pub fn word(&self, word: &str) -> Result<&str> {
        let reply = self.reply(word)?;
        if reply.refused_connection() {
            return Err(self.unreachable(
                "it runs, but its client port is closed. A Keeper that starts opens that port when it has a leader",
            ));
        }
        if reply.status != 0 {
            return Err(self.unreachable(format!("its client port: {}", reply.no_connection())));
        }
        if reply.out.is_empty() {
            return Err(self.unreachable(format!("add `{word}` to its four_letter_word_white_list and restart it")));
        }
        Ok(reply.out)
    }

    /// Why a keeper-client query did not do what it should. keeper-client exits with 0 when Keeper
    /// refuses, so only the message tells.
    pub fn failure(&self, reply: &Reply<'_>) -> Error {
        if reply.timed_out() {
            return self.unknown("no answer within 15 seconds, so the ensemble may have lost its quorum");
        }
        if reply.err.contains("All connection tries failed") {
            let detail =
                reply.err.lines().nth(1).and_then(|line| line.split(" (version").next()).unwrap_or("no message");
            let password = self.text("password").is_ok_and(|count| count.trim() != "0");
            return self.unreachable(if password {
                format!(
                    "it accepts no clients ({detail}). It asks for a password. keephouse uses client_password from the \
                     Keeper's own configuration when it is not hashed there, but clickhouse-keeper-client 26.3 can take \
                     one only as an argument that every user of the machine can read, so there keephouse does not pass it"
                )
            } else {
                format!(
                    "it accepts no clients ({detail}). Either it was not added to the ensemble yet, or the ensemble has \
                     no quorum"
                )
            });
        }
        let line = reply.err.lines().next().unwrap_or("no message").chars().take(300).collect::<String>();
        let Some(error) = line.strip_prefix("Coordination error: ") else {
            return if line.starts_with("Syntax error") { self.refused(line) } else { self.unknown(line) };
        };
        match error.split(", path").next().unwrap_or(error) {
            "Unimplemented" => self.refused(
                "it does not take membership changes. Set enable_reconfiguration to true in every Keeper's \
                 configuration and restart them one at a time",
            ),
            "Not authenticated" | "No authentication" => self.refused(
                "it wants an identity. keephouse uses zookeeper.identity from the Keeper's own configuration, and \
                 clickhouse-keeper-client 26.3 cannot take one from there",
            ),
            "Bad arguments" | "Bad version" | "No node" | "Node exists" | "Not empty" => self.refused(error),
            _ => self.unknown(line),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting_keeps_every_character() {
        assert_eq!(sh("it's"), r"'it'\''s'");
        assert_eq!(quoted(r"a\'b"), r"'a\\\'b'");
        assert_eq!(quoted("a\0b"), r"'a\0b'");
    }

    fn reply<'a>(status: i32, out: &'a str, err: &'a str) -> Reply<'a> {
        Reply { status, out, err }
    }

    #[test]
    fn a_keeper_without_a_leader_has_no_role() {
        assert_eq!(reply(1, "", "k4: connect: Connection refused").role(), Ok(None));
        assert_eq!(reply(0, NOT_SERVING, "").role(), Ok(None));
        for role in ["leader", "standalone", "follower"] {
            let mntr = format!("zk_version\tv26.8.74.6\nzk_server_state\t{role}\n");
            assert_eq!(reply(0, &mntr, "").role(), Ok(Some(role)));
        }
        reply(0, "", "").role().expect_err("`mntr` is not allowed there");
        reply(124, "", "").role().expect_err("a firewall drops the packets");
        reply(1, "", "k4: Name or service not known").role().unwrap_err();
    }

    #[test]
    fn a_host_without_an_address_is_not_a_closed_port() {
        // What bash 5.2 says, with the resolver messages of glibc and musl.
        for why in ["Name or service not known", "Name does not resolve", "System error"] {
            let err = format!("bash: line 1: k4: {why}\nbash: line 1: /dev/tcp/k4/9234: Invalid argument\n");
            assert_eq!(reply(1, "", &err).unknown_host().as_deref(), Some(why));
        }
        let closed = "k4: connect: Connection refused\nk4: line 1: /dev/tcp/k4/9234: Connection refused\n";
        assert_eq!(reply(1, "", closed).unknown_host(), None);
        assert_eq!(reply(1, "", closed).no_connection(), "Connection refused");
        assert_eq!(reply(124, "", "").unknown_host(), None);
        assert_eq!(reply(124, "", "").no_connection(), "no answer within 5 seconds");
    }
}
