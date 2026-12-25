//! What [`ExecSql`] makes of a node, or a provider, that misbehaves.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::node;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{Error, Node, Result};
use keephouse_server::{Credentials, ExecSql};

const ONE_ROW: &str = r#"{"meta":[{"name":"a","type":"UInt8"}],"data":[[1]],"rows":1}"#;

/// Answers the n-th script with the n-th reply, and every later one with the last.
struct Fake {
    replies: Vec<Reply>,
    scripts: Mutex<Vec<Script>>,
    files: Mutex<Vec<File>>,
    /// No file reaches the node.
    no_files: Option<fn() -> Error>,
}

#[derive(Debug, Clone, PartialEq)]
struct File {
    path: String,
    contents: Vec<u8>,
    mode: u32,
    owner: String,
}

#[derive(Clone, Default)]
struct Reply {
    /// The provider fails instead of answering.
    error: Option<fn() -> Error>,
    stdout: String,
    /// The exit status the script reports for the client. `None` leaves the last line out.
    client: Option<&'static str>,
    stderr: &'static str,
    truncated: bool,
}

fn reply(client: &'static str, stderr: &'static str) -> Reply {
    let stdout = if client == "0" { ONE_ROW.into() } else { String::new() };
    Reply { stdout, client: Some(client), stderr, ..Reply::default() }
}

#[async_trait]
impl NodeExec for Fake {
    async fn run(&self, _: &Node, script: &Script) -> Result<Output> {
        let mut scripts = self.scripts.lock().unwrap();
        let reply = self.replies[scripts.len().min(self.replies.len() - 1)].clone();
        scripts.push(script.clone());
        if let Some(error) = reply.error {
            return Err(error());
        }
        let id = script.label.rsplit(' ').next().unwrap();
        let last = reply.client.map_or(String::new(), |status| format!("\nkeephouse {id} {status}\n"));
        let stdout = format!("{}{last}", reply.stdout);
        Ok(Output { status: 0, stdout, stderr: reply.stderr.into(), truncated: reply.truncated })
    }

    async fn put_file(&self, _: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        if let Some(error) = self.no_files {
            return Err(error());
        }
        let file = File { path: path.into(), contents: contents.into(), mode, owner: owner.into() };
        self.files.lock().unwrap().push(file);
        Ok(())
    }
}

fn fake(replies: &[Reply]) -> (Arc<Fake>, ExecSql) {
    connect(Fake { replies: replies.to_vec(), scripts: Mutex::default(), files: Mutex::default(), no_files: None })
}

fn connect(fake: Fake) -> (Arc<Fake>, ExecSql) {
    let fake = Arc::new(fake);
    let credentials = Credentials::new("ops", Some("hunter2".into())).unwrap();
    (Arc::clone(&fake), ExecSql::new(fake, credentials))
}

async fn error_of(replies: &[Reply], reads: bool) -> (Option<i32>, String) {
    let (_, sql) = fake(replies);
    let node = node("n", "127.0.0.1");
    let result = if reads {
        sql.query(&node, &Query::new("SELECT 1")).await.map(drop)
    } else {
        sql.execute(&node, &Query::new("DROP TABLE t")).await
    };
    match result {
        Err(Error::Sql { code, message, .. }) => (code, message),
        other => panic!("expected an error, got {other:?}"),
    }
}

#[tokio::test]
async fn output_cut_short_is_never_a_short_result() {
    let whole = reply("0", "");
    let flagged = Reply { truncated: true, ..whole.clone() };
    let no_last_line = Reply { client: None, ..whole.clone() };
    let cut = Reply { stdout: ONE_ROW[..40].into(), client: None, truncated: true, ..whole.clone() };
    for (reply, expected) in [(flagged, "cut short"), (cut, "cut short"), (no_last_line, "did not finish")] {
        let (code, message) = error_of(&[reply], true).await;
        assert!(code.is_none() && message.contains(expected), "{message}");
    }
    let (_, sql) = fake(&[whole]);
    assert_eq!(sql.query(&node("n", "127.0.0.1"), &Query::new("SELECT 1")).await.unwrap().rows.len(), 1);
}

#[tokio::test]
async fn a_statement_with_an_unknown_end_says_so() {
    let lost = Reply { client: None, ..reply("0", "") };
    let killed = reply("137", "Killed");
    let broken = reply(
        "210",
        "Code: 210. DB::NetException: Connection reset by peer, while reading from socket. (NETWORK_ERROR)",
    );
    // As the client says it when the server dies while it works on the statement.
    let died = reply(
        "32",
        "Code: 32. DB::Exception: Attempt to read after eof: while receiving packet from 127.0.0.1:9001, local address: \
         127.0.0.1:58120. (ATTEMPT_TO_READ_AFTER_EOF)",
    );
    let silent = reply(
        "209",
        "Code: 209. DB::NetException: Timeout exceeded while reading from socket (127.0.0.1:9001, 300000 ms): while \
         receiving packet from 127.0.0.1:9001. (SOCKET_TIMEOUT)",
    );
    for reply in [lost, killed, broken, died, silent] {
        let (code, message) = error_of(&[reply], false).await;
        assert!(code.is_none() && message.contains("may or may not have run"), "{message}");
    }
    let refused = reply("210", "Code: 210. DB::NetException: Connection refused (localhost:9000). (NETWORK_ERROR)\n\n");
    let missing = reply("127", "sh: 2: clickhouse-client: not found");
    for (reply, expected) in [(refused, "cannot connect"), (missing, "cannot run clickhouse-client")] {
        let (_, sql) = fake(&[reply]);
        let result = sql.execute(&node("n", "127.0.0.1"), &Query::new("DROP TABLE t")).await;
        let Err(Error::NotSent { node, message }) = result else { panic!("{expected}: {result:?}") };
        assert!(node == "ch1" && message.contains(expected), "{message}");
    }
}

#[tokio::test]
async fn what_the_provider_never_sent_did_not_run() {
    let offline: fn() -> Error = || Error::NotSent { node: "ch1".into(), message: "the agent is offline".into() };
    let full: fn() -> Error =
        || Error::Exec { node: "ch1".into(), status: "1".into(), stderr: "No space left on device".into() };
    let node = node("n", "127.0.0.1");
    let change = Query::new("DROP TABLE t");
    // Nothing runs, so there is nothing to cancel.
    let (fake, sql) = fake(&[Reply { error: Some(offline), ..Reply::default() }]);
    let error = sql.execute(&node, &change).await.unwrap_err();
    assert_eq!(error.to_string(), offline().to_string());
    assert!(matches!(error, Error::NotSent { .. }) && fake.scripts.lock().unwrap().len() == 1, "{error:?}");

    for (no_files, expected) in [(offline, "the agent is offline"), (full, "No space left on device")] {
        let (fake, sql) = connect(Fake {
            replies: vec![reply("0", "")],
            scripts: Mutex::default(),
            files: Mutex::default(),
            no_files: Some(no_files),
        });
        for query in [change.clone(), change.clone().secret()] {
            let result = sql.execute(&node, &query).await;
            let Err(Error::NotSent { message, .. }) = result else { panic!("{expected}: {result:?}") };
            assert!(message.contains(expected), "{message}");
        }
        assert!(fake.scripts.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_secret_statement_reaches_the_node_only_as_a_file() {
    let node = node("n", "127.0.0.1");
    let query = Query::new("CREATE USER a IDENTIFIED BY {p:String}").param("p", "swordfish").secret();
    // Nothing that comes back opens with the key of this run.
    let garbled = Reply { stdout: "hunter2".into(), client: Some("sealed"), stderr: "hunter2", ..Reply::default() };
    let cut = Reply { stdout: "hunter2".into(), stderr: "hunter2", truncated: true, ..Reply::default() };
    let unfinished = Reply { truncated: false, ..cut.clone() };
    for (reply, expected) in
        [(garbled, "cannot be opened"), (cut, "was cut short"), (unfinished, "did not finish (status 0)")]
    {
        let (fake, sql) = fake(&[reply]);
        let error = sql.execute(&node, &query).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
        assert!(!format!("{error} {error:?}").contains("hunter2"), "{error:?}");
        let (scripts, files) = (fake.scripts.lock().unwrap(), fake.files.lock().unwrap());
        assert!(scripts.len() == 1 && !format!("{scripts:?}").contains("swordfish"), "{scripts:?}");
        let [_, file] = &files[..] else { panic!("a password and a statement, not {files:?}") };
        assert!(file.path.starts_with("/run/keephouse-server-secret-") && file.mode == 0o600, "{file:?}");
        assert_eq!(file.owner, "root:root");
        let contents = String::from_utf8(file.contents.clone()).unwrap();
        let (key, script) = contents.split_once('\n').unwrap();
        assert!(script.contains("swordfish") && !scripts[0].body.contains(key), "{contents}");
    }

    // Keeper would keep it.
    let (fake_node, sql) = fake(&[reply("0", "")]);
    let everywhere = Query::new("CREATE USER a ON CLUSTER main IDENTIFIED BY 'swordfish'").secret();
    let error = sql.execute(&node, &everywhere).await.unwrap_err();
    assert!(matches!(&error, Error::Refused(why) if why[0].rule == "secret-in-transit"), "{error:?}");
    assert!(error.to_string().contains("run it on each node") && !error.to_string().contains("swordfish"), "{error}");
    assert!(fake_node.scripts.lock().unwrap().is_empty() && fake_node.files.lock().unwrap().is_empty());

    let (_, sql) = fake(&[Reply { client: Some("no-openssl"), ..Reply::default() }]);
    let error = sql.execute(&node, &query).await.unwrap_err();
    assert!(matches!(&error, Error::Refused(why) if why[0].rule == "secret-in-transit"), "{error:?}");
    let (_, sql) = fake(&[Reply { client: Some("no-file"), ..Reply::default() }]);
    let error = sql.execute(&node, &query).await.unwrap_err();
    assert!(matches!(error, Error::NotSent { .. }), "{error:?}");
}

#[tokio::test]
async fn the_clients_question_for_the_password_is_not_part_of_an_error() {
    for (said, expected) in [
        ("Password for user (ops): ", "it said nothing"),
        ("Password for user (ops): Killed", "Killed"),
        ("Bad arguments", "Bad arguments"),
    ] {
        let (_, message) = error_of(&[reply("1", said)], true).await;
        assert!(message.contains(expected) && !message.contains("Password for"), "{message}");
    }
}

#[tokio::test]
async fn when_the_provider_gives_up_a_change_is_cancelled_and_said_to_be_uncertain() {
    let lost: fn() -> Error =
        || Error::Cloud { operation: "GetCommandInvocation".into(), message: "throttled".into(), retryable: true };
    let slow: fn() -> Error = || Error::Timeout { what: "a script".into(), after: Duration::from_secs(45) };
    let node = node("n", "127.0.0.1");
    for (error, expected) in
        [(lost, "GetCommandInvocation: throttled; "), (slow, "timed out after 30s waiting for query")]
    {
        let (fake, sql) = fake(&[Reply { error: Some(error), ..Reply::default() }, reply("0", "")]);
        let error = sql.execute(&node, &Query::new("DROP TABLE t")).await.unwrap_err().to_string();
        assert!(error.contains(expected) && error.contains("look at the cluster before running it again"), "{error}");
        let scripts = fake.scripts.lock().unwrap();
        let id = scripts[0].body.split_once("--query_id=").unwrap().1.split(' ').next().unwrap();
        assert_eq!(scripts.len(), 2);
        assert!(scripts[1].body.contains(&format!("KILL QUERY WHERE query_id = '{id}'")), "{}", scripts[1].body);
    }
    // A read changes nothing, so its error stays what the provider said.
    let (_, sql) = fake(&[Reply { error: Some(lost), ..Reply::default() }]);
    let error = sql.query(&node, &Query::new("SELECT 1")).await.unwrap_err();
    assert!(matches!(error, Error::Cloud { retryable: true, .. }), "{error:?}");
}

#[tokio::test]
async fn the_password_goes_to_a_root_only_file_once_per_node() {
    let (fake, sql) = fake(&[reply("0", "")]);
    for id in ["a", "b", "a", "b"] {
        sql.query(&node(id, "127.0.0.1"), &Query::new("SELECT 1")).await.unwrap();
    }
    let files = fake.files.lock().unwrap().clone();
    let path = files[0].path.clone();
    assert!(path.starts_with("/run/keephouse-server-password-"), "{path}");
    let expected = File { path: path.clone(), contents: b"hunter2".into(), mode: 0o600, owner: "root:root".into() };
    assert_eq!(files, [expected.clone(), expected]);
    for script in fake.scripts.lock().unwrap().iter() {
        assert!(!format!("{script:?}").contains("hunter2"));
    }
    // Another run may use another user, so it has a file of its own.
    let (other, sql) = self::fake(&[reply("0", "")]);
    sql.query(&node("a", "127.0.0.1"), &Query::new("SELECT 1")).await.unwrap();
    assert_ne!(other.files.lock().unwrap()[0].path, path);
}

#[tokio::test]
async fn a_lost_password_file_is_written_again_once() {
    let node = node("n", "127.0.0.1");
    let gone = reply("no-password", "cat: /run/x: No such file or directory");
    let (fake, sql) = fake(&[reply("0", ""), gone.clone(), reply("0", "")]);
    sql.query(&node, &Query::new("SELECT 1")).await.unwrap();
    sql.query(&node, &Query::new("SELECT 1")).await.unwrap();
    assert_eq!((fake.files.lock().unwrap().len(), fake.scripts.lock().unwrap().len()), (2, 3));

    // It does not go on forever.
    let (fake, sql) = self::fake(&[reply("0", ""), gone]);
    sql.query(&node, &Query::new("SELECT 1")).await.unwrap();
    let error = sql.query(&node, &Query::new("SELECT 1")).await.unwrap_err().to_string();
    assert!(error.contains("cannot be read there"), "{error}");
    assert_eq!(fake.scripts.lock().unwrap().len(), 3);

    let refused = "Password for user (ops): Code: 516. DB::Exception: Received from localhost:9000. DB::Exception: ops: Authentication failed. (AUTHENTICATION_FAILED)";
    let (code, message) = error_of(&[reply("4", refused)], true).await;
    assert_eq!(code, Some(516));
    assert!(message.contains("Check the configured user and password"), "{message}");
}

#[tokio::test]
async fn values_that_the_client_would_work_out_are_refused() {
    let (fake, sql) = fake(&[reply("0", "")]);
    let node = node("n", "127.0.0.1");
    let error = sql.execute(&node, &Query::new("INSERT INTO t VALUES (now())")).await.unwrap_err();
    assert!(matches!(&error, Error::Config(message) if message.contains("INSERT ... SELECT")), "{error:?}");
    assert!(fake.scripts.lock().unwrap().is_empty());
}
