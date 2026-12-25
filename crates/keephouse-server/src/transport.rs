//! The part both implementations share: retry, cancel after a timeout, and explain a failure.

use std::future::Future;
use std::time::Duration;

use backon::{ExponentialBuilder, Retryable as _};
use keephouse_core::sql::{Query, Rows};
use keephouse_core::{Error, Node, Refusal, Result};

use crate::reply;
use crate::statement::Statement;

/// Why a statement has no usable answer.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The statement cannot be sent, whatever state the server is in.
    Unsent(String),
    /// The server never saw the statement.
    Unreachable {
        message: String,
        retry: bool,
    },
    /// The server said no.
    Server {
        code: i32,
        message: String,
    },
    /// The statement was sent, but what the server made of it is not known. `said` holds words of somebody else,
    /// which may repeat the statement or its answer.
    Unclear {
        what: String,
        said: String,
    },
    TimedOut,
    /// The provider that runs commands on the node gave up, and does not know how far it got.
    Lost(Error),
    /// Already explained, and nothing was sent.
    Other(Error),
}

impl Failure {
    pub(crate) fn unclear(what: impl Into<String>) -> Self {
        Self::Unclear { what: what.into(), said: String::new() }
    }
}

pub(crate) trait Transport: Sync {
    /// Send one statement and return the raw answer. Give up after `statement.timeout`.
    fn send(&self, node: &Node, statement: &Statement) -> impl Future<Output = Result<Vec<u8>, Failure>> + Send;
}

pub(crate) async fn query(transport: &impl Transport, node: &Node, query: &Query) -> Result<Rows> {
    let statement = prepare(node, query, true)?;
    let answer = run(transport, node, &statement).await?;
    reply::rows(&answer).map_err(|failure| explain(failure, node, &statement))
}

pub(crate) async fn execute(transport: &impl Transport, node: &Node, query: &Query) -> Result<()> {
    let statement = prepare(node, query, false)?;
    run(transport, node, &statement).await.map(drop)
}

fn prepare(node: &Node, query: &Query, reads: bool) -> Result<Statement> {
    let statement = Statement::new(query, reads).map_err(|message| unsent(node, message))?;
    if statement.secret && statement.on_cluster {
        let refusal = Refusal::new(
            "secret-in-transit",
            "ON CLUSTER leaves the statement readable in Keeper, for a week by default, with the secret in it",
        );
        return Err(refusal.with_fix("Leave out ON CLUSTER and run it on each node").into());
    }
    Ok(statement)
}

async fn run(transport: &impl Transport, node: &Node, statement: &Statement) -> Result<Vec<u8>> {
    tracing::debug!(node = %node.name, query_id = %statement.id, reads = statement.reads, "running a statement");
    let retries = if statement.reads { 2 } else { 0 };
    let backoff = ExponentialBuilder::default().with_min_delay(Duration::from_millis(200)).with_max_times(retries);
    let answer = (|| transport.send(node, statement))
        .retry(backoff)
        .when(|failure| matches!(failure, Failure::Unreachable { retry: true, .. }))
        .await;
    match answer {
        Err(Failure::TimedOut) => {
            let fate = cancel(transport, node, statement).await;
            let what = format!("query {} on {}; {fate}", statement.id, node.name);
            Err(Error::Timeout { what, after: statement.timeout })
        }
        Err(Failure::Lost(error)) if !statement.reads => {
            let fate = cancel(transport, node, statement).await;
            let message = format!("{error}; {fate} [query {}]", statement.id);
            Err(Error::Sql { node: node.name.clone(), code: None, message })
        }
        other => other.map_err(|failure| explain(failure, node, statement)),
    }
}

/// Ask the server to stop a statement nobody waits for any more, and say what is known about it.
async fn cancel(transport: &impl Transport, node: &Node, statement: &Statement) -> String {
    // 26.12 answers "nothing to kill" with an error; 26.3 and 26.8, with no rows.
    const NOTHING_TO_KILL: i32 = 785;
    let fate = match transport.send(node, &Statement::kill(&statement.id)).await {
        Ok(answer) if String::from_utf8_lossy(&answer).contains(&statement.id) => "the server was told to cancel it",
        Ok(_) | Err(Failure::Server { code: NOTHING_TO_KILL, .. }) => "it is no longer running",
        Err(_) => "it may still be running, because the server could not be asked to cancel it",
    };
    if statement.reads {
        return fate.into();
    }
    // Cancelling ends the wait for a mutation or for other hosts, not the work.
    format!(
        "{fate}. It may have run in full or in part, and a mutation or an ON CLUSTER statement goes on by itself: \
         look at the cluster before running it again"
    )
}

fn unsent(node: &Node, message: String) -> Error {
    Error::NotSent { node: node.name.clone(), message }
}

/// Only the name that ClickHouse puts after its words, such as `UNKNOWN_TABLE`. The words may repeat the statement.
fn without_words(message: &str) -> String {
    let name = message.strip_suffix(')').and_then(|m| m.rsplit_once('(')).map(|(_, name)| name);
    let name =
        name.filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_uppercase() || b"_0123456789".contains(&b)));
    format!("{} (what it said is left out, because it may repeat a secret)", name.unwrap_or("it refused the statement"))
}

fn explain(failure: Failure, node: &Node, statement: &Statement) -> Error {
    const READONLY: i32 = 164;
    const AUTHENTICATION_FAILED: i32 = 516;
    let id = &statement.id;
    let (code, message) = match failure {
        Failure::Lost(error) | Failure::Other(error) => return error,
        Failure::Unsent(message) => return unsent(node, message),
        Failure::TimedOut => (None, format!("query {id} timed out")),
        Failure::Unreachable { message, .. } => {
            let advice = if message.contains("certificate") {
                "Check that `ca_file` in `access` holds the certificate of the authority that signed the server's, and that \
                 the server's is for this address"
            } else {
                "Check that the server runs and accepts connections"
            };
            return unsent(node, format!("cannot connect: {message}. {advice}"));
        }
        Failure::Server { code, message } => {
            let advice = match code {
                // The rest of this message is about resetting a forgotten password.
                AUTHENTICATION_FAILED => ". Check the configured user and password",
                READONLY if message.starts_with("Cannot modify") => {
                    ". Use a ClickHouse user whose profile does not set readonly = 1"
                }
                _ => "",
            };
            let shown = match code {
                _ if statement.secret => without_words(&message),
                AUTHENTICATION_FAILED => message.lines().next().unwrap_or_default().into(),
                _ => message,
            };
            (Some(code), format!("{shown}{advice} [code {code}, query {id}]"))
        }
        Failure::Unclear { what, said } => {
            let said = if said.is_empty() || statement.secret { String::new() } else { format!(": {said}") };
            let advice = if statement.reads {
                ""
            } else {
                ". The statement may or may not have run: look at the cluster before running it again"
            };
            (None, format!("{what}{said}{advice} [query {id}]"))
        }
    };
    Error::Sql { node: node.name.clone(), code, message }
}

#[cfg(test)]
mod tests {
    use keephouse_testkit::SimCluster;

    use super::*;

    #[test]
    fn a_certificate_that_is_not_trusted_names_the_setting_for_it() {
        let node = SimCluster::shape(1, 1).build().node("s1r1");
        let statement = Statement::new(&Query::new("SELECT 1"), true).unwrap();
        let said = |message: &str| {
            explain(Failure::Unreachable { message: message.into(), retry: true }, &node, &statement).to_string()
        };
        assert!(said("invalid peer certificate: UnknownIssuer").contains("`ca_file` in `access`"));
        assert!(!said("Connection refused").contains("ca_file"));
    }
}
