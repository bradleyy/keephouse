use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::sql::{Query, Rows, Sql, literal};
use keephouse_core::{Error, Node, NodeId, Result};
use secrecy::ExposeSecret as _;

use crate::credentials::Credentials;
use crate::statement::Statement;
use crate::transport::{self, Failure, Transport};
use crate::{reply, seal};

/// What this crate puts on a node, readable by root only. `/run` is in memory, so a reboot removes it.
const FILES: &str = "keephouse-server-";

/// How to reach the server as the node's own account. keephouse-bootstrap writes it. It names a port that stays open
/// while clients are kept away.
const NODE_CLIENT: &str = "/etc/keephouse/client.xml";

/// Runs SQL with `clickhouse-client` on the node itself, over [`NodeExec`].
///
/// The client uses the node's own configuration for the server's address and TLS. On a node with
/// `/etc/keephouse/client.xml`, which keephouse-bootstrap writes, that is this file, and `default` without a password
/// stands for the account in it: such a node has no user `default`. Another user without a password is
/// looked for in the client's usual configuration only. The node needs `sh`, `cat`, `find` and `timeout`, which
/// ClickHouse's distroless images lack.
///
/// A password given in [`Credentials`] is written to a root-only file on the node, with
/// [`NodeExec::put_file`]; it never appears in a command, a process list or an environment. The next
/// run that is at least an hour later, or a reboot, removes the file.
///
/// A [secret](Query::secret) statement goes to the node the same way, and the answer comes back encrypted, so that
/// the provider can keep commands and outputs without learning either. That needs `openssl` on the node. Without
/// it the statement is refused with `secret-in-transit`. The file is gone before the statement runs. If the script never
/// starts, it stays, like a password.
///
/// The client can work out what an `INSERT` stores before it sends the rows, and does it as itself:
/// `currentUser()` is empty and `currentDatabase()` another one. So `VALUES` may hold only plain
/// values and parameters here; anything else is refused, and `INSERT ... SELECT` is the way to write
/// it. The same goes, without a refusal, for the `DEFAULT` of a column that a row leaves out. Name
/// the columns, as in `INSERT INTO t (a, b)`, and the server fills in the others.
pub struct ExecSql {
    exec: Arc<dyn NodeExec>,
    credentials: Credentials,
    /// Not shared with other runs, which may use another user.
    password_file: String,
    /// Nodes that were given the password file.
    prepared: Mutex<BTreeSet<NodeId>>,
}

impl ExecSql {
    #[must_use]
    pub fn new(exec: Arc<dyn NodeExec>, credentials: Credentials) -> Self {
        let password_file = format!("/run/{FILES}password-{}", uuid::Uuid::new_v4());
        Self { exec, credentials, password_file, prepared: Mutex::new(BTreeSet::new()) }
    }

    async fn put(&self, node: &Node, path: &str, contents: &str) -> Result<(), Failure> {
        let put = self.exec.put_file(node, path, contents.as_bytes(), 0o600, "root:root").await;
        put.map_err(|error| match error {
            Error::NotSent { .. } | Error::Refused(_) => Failure::Other(error),
            // The file may be there. The statement is not.
            error => Failure::Unsent(format!("cannot write {path} on the node: {error}")),
        })
    }

    /// Returns whether the file was written by an earlier call, and so may be gone.
    async fn put_password(&self, node: &Node) -> Result<bool, Failure> {
        let Some(password) = &self.credentials.password else { return Ok(false) };
        if self.prepared().contains(&node.id) {
            return Ok(true);
        }
        self.put(node, &self.password_file, password.expose_secret()).await?;
        self.prepared().insert(node.id.clone());
        Ok(false)
    }

    fn prepared(&self) -> std::sync::MutexGuard<'_, BTreeSet<NodeId>> {
        self.prepared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn script(&self, statement: &Statement) -> String {
        let id = &statement.id;
        let Credentials { user, password, database } = &self.credentials;
        let user_option = format!("--user={}", shell_quote(user));
        // `--password` without a value makes the client ask for it, and without a terminal it reads
        // the answer from its input. A password in the environment would lose against one in the
        // node's own client configuration.
        let (login, answer) = match password {
            Some(_) => (
                format!(
                    "password=$(cat {}) || finish no-password\n\
                     set -- {user_option} --password\n\
                     [ ! -f {NODE_CLIENT} ] || set -- --config-file={NODE_CLIENT} \"$@\"\n",
                    self.password_file
                ),
                "printf '%s\\n' \"$password\"; ",
            ),
            None if user == "default" => (
                format!(
                    "if [ -f {NODE_CLIENT} ]; then set -- --config-file={NODE_CLIENT}; else set -- {user_option}; fi\n"
                ),
                "",
            ),
            // The password in the node's file belongs to another user.
            None => (format!("set -- {user_option}\n"), ""),
        };
        // The data goes to the client's input and not next to the SQL: there the client would end it
        // at a blank line, and take `-- { error 60 }` in it as an order to ignore that error.
        let (sql, data) = match statement.data {
            Some(at) => (&statement.sql[..at], inline_data(&statement.sql[at..])),
            None => (statement.sql.as_str(), ""),
        };
        // Values travel as SQL in a file: no size limit, and not in the process list.
        let settings = statement.settings.iter().map(|(name, value)| format!("{name} = {}", literal(value)));
        let params = statement.params.iter().map(|(name, value)| format!("param_{name} = {}", literal(value)));
        let set = settings.chain(params).collect::<Vec<_>>().join(", ");
        let set = if set.is_empty() { set } else { format!("SET {set};\n") };
        // The server logs that `SET` too, with the parameters in it, unless logging is off before it comes.
        let log = statement.settings.get("log_queries").map(|value| format!("SET log_queries = {};\n", literal(value)));
        let seconds = statement.timeout.as_secs_f64().ceil().max(1.0);
        // The last line proves that the output is whole and carries the client's exit status. The
        // script itself always exits 0: the client's status can be any number, and SSM reads some
        // of them as an order, 194 as "reboot".
        format!(
            "finish() {{ printf '\\nkeephouse %s %s\\n' {id} \"$1\"; exit 0; }}\n\
             find /run -maxdepth 1 -name '{FILES}*' -mmin +60 -delete 2> /dev/null\n\
             {login}\
             {{ {answer}printf '%s' {data}; }} | timeout -k 5 {seconds} clickhouse-client \"$@\"{database} \
             --query_id={id} --queries-file=/dev/fd/3 {output} 3<<'END-{id}'\n\
             {log}{set}{sql}\n\
             END-{id}\n\
             finish $?\n",
            log = log.unwrap_or_default(),
            data = shell_quote(data),
            database = database.as_ref().map_or_else(String::new, |name| format!(" --database={}", shell_quote(name))),
            output = if statement.reads { "--format=JSONCompact" } else { "> /dev/null" },
        )
    }

    /// Runs `script`, out of sight when the statement is a secret.
    async fn run(&self, node: &Node, statement: &Statement, script: &str) -> Result<Output, Failure> {
        let id = &statement.id;
        let key = statement.secret.then(seal::new_key);
        let body = match &key {
            Some(key) => {
                let file = format!("/run/{FILES}secret-{id}");
                self.put(node, &file, &format!("{key}\n{script}")).await?;
                seal::runner(id, &file)
            }
            None => script.to_owned(),
        };
        let run = Script::new(format!("clickhouse-client, query {id}"), body)
            .with_timeout(statement.timeout.saturating_add(Duration::from_secs(15)));
        let output = self.exec.run(node, &run).await.map_err(|error| match error {
            Error::Timeout { .. } => Failure::TimedOut,
            Error::NotSent { .. } => Failure::Other(error),
            error => Failure::Lost(error),
        })?;
        match key {
            Some(key) => seal::open(&key, id, node, output),
            None => Ok(output),
        }
    }

    /// Reads the client's exit status and output, or `None` when the node has lost the password file.
    fn answer(&self, statement: &Statement, output: Output, waited: Duration) -> Result<Option<Vec<u8>>, Failure> {
        let Output { status, stdout, stderr, truncated } = output;
        let prompt = format!("Password for user ({}): ", self.credentials.user);
        let said = stderr.strip_prefix(&prompt).unwrap_or(&stderr).trim();
        let said = if said.is_empty() { "it said nothing" } else { said };
        let cut_short = Failure::unclear(format!(
            "the answer was cut short after {} bytes by the channel to the node; ask for less",
            stdout.len()
        ));
        let (answer, client) = match stdout.rsplit_once(&format!("keephouse {} ", statement.id)) {
            Some((answer, client)) => (answer, client.trim()),
            None if truncated => return Err(cut_short),
            None => {
                let what = format!("the script on the node did not finish (status {status})");
                return Err(Failure::Unclear { what, said: said.into() });
            }
        };
        match client {
            "0" if statement.reads && truncated => Err(cut_short),
            "0" => Ok(Some(answer.as_bytes().to_vec())),
            "no-password" => Ok(None),
            _ => Err(match reply::server_error(said) {
                Some(Failure::Server { code, message }) if !said.contains("Received from ") => local(code, message),
                Some(failure) => failure,
                // `timeout` reports 124, or 137 when the client had to be killed.
                None if ["124", "137"].contains(&client) && waited >= statement.timeout => Failure::TimedOut,
                None if ["126", "127"].contains(&client) => {
                    Failure::Unsent(format!("the node cannot run clickhouse-client: {said}"))
                }
                None => Failure::Unclear {
                    what: format!("clickhouse-client ended with status {client}"),
                    said: said.into(),
                },
            }),
        }
    }
}

/// An error the client raised itself. It checks syntax before it sends anything, so most of them
/// are what the server would have said.
fn local(code: i32, message: String) -> Failure {
    const ATTEMPT_TO_READ_AFTER_EOF: i32 = 32;
    const SOCKET_TIMEOUT: i32 = 209;
    const NETWORK_ERROR: i32 = 210;
    match code {
        NETWORK_ERROR if message.contains("Connection refused") => Failure::Unreachable { message, retry: false },
        ATTEMPT_TO_READ_AFTER_EOF | SOCKET_TIMEOUT | NETWORK_ERROR => {
            Failure::Unclear { what: "the connection broke before the server answered".into(), said: message }
        }
        _ => Failure::Server { code, message },
    }
}

/// What the server takes as data: not the spaces after the format's name, nor one line break.
fn inline_data(after_format: &str) -> &str {
    let data = after_format.trim_start_matches([' ', '\t', '\x0c']);
    let data = data.strip_prefix('\r').unwrap_or(data);
    data.strip_prefix('\n').unwrap_or(data)
}

fn shell_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

impl Transport for ExecSql {
    async fn send(&self, node: &Node, statement: &Statement) -> Result<Vec<u8>, Failure> {
        if statement.computes_values {
            // Not `Unsent`: that can go better the next time.
            return Err(Failure::Other(Error::Config(
                "clickhouse-client would work out these VALUES itself, as another user and in another database; use \
                 INSERT ... SELECT, or plain values"
                    .into(),
            )));
        }
        let script = self.script(statement);
        loop {
            let old = self.put_password(node).await?;
            let started = Instant::now();
            let output = self.run(node, statement, &script).await?;
            match self.answer(statement, output, started.elapsed())? {
                Some(answer) => return Ok(answer),
                // The node restarted, or another run removed the old file. Nothing ran, so write it again.
                None if old => _ = self.prepared().remove(&node.id),
                None => {
                    return Err(Failure::Unsent(format!(
                        "{} was written on the node but cannot be read there",
                        self.password_file
                    )));
                }
            }
        }
    }
}

#[async_trait]
impl Sql for ExecSql {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        transport::query(self, node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        transport::execute(self, node, query).await
    }
}
