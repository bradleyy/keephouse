//! What [`DirectSql`] does when the connection, or whatever answers on it, misbehaves.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::node;
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{Error, Result};
use keephouse_server::{Credentials, DirectSql};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use wiremock::matchers::{body_string_contains, method};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const ONE_ROW: &str = r#"{"meta":[{"name":"a","type":"UInt8"}],"data":[[1]],"rows":1}"#;

/// Answers as ClickHouse does: with the id of the query it was sent.
struct ClickHouse(ResponseTemplate);

impl Respond for ClickHouse {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        self.0.clone().insert_header("X-ClickHouse-Query-Id", query_id(request))
    }
}

fn query_id(request: &Request) -> String {
    request.url.query_pairs().find(|(name, _)| name == "query_id").unwrap().1.into_owned()
}

fn ok(body: &str) -> ClickHouse {
    ClickHouse(ResponseTemplate::new(200).set_body_string(body))
}

fn client(port: u16) -> DirectSql {
    DirectSql::plain(port, Credentials::new("ops", Some("hunter2é".into())).unwrap()).unwrap()
}

fn message<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Err(Error::Sql { code: None, message, .. }) => message,
        other => panic!("expected an error without a ClickHouse code, got {other:?}"),
    }
}

fn not_sent<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Err(Error::NotSent { node, message }) if node == "ch1" => message,
        other => panic!("nothing should have been sent, got {other:?}"),
    }
}

#[tokio::test]
async fn the_password_travels_in_a_header_only() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ok(ONE_ROW)).mount(&server).await;
    let sql = client(server.address().port());
    let query = Query::new("SELECT {a:String}").param("a", "secret-ish").setting("max_threads", 1);
    assert_eq!(sql.query(&node("n", "127.0.0.1"), &query).await.unwrap().rows.len(), 1);
    sql.execute(&node("n", "127.0.0.1"), &query).await.unwrap();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for (request, readonly) in requests.iter().zip([true, false]) {
        let basic = "Basic b3BzOmh1bnRlcjLDqQ=="; // ops:hunter2é
        assert_eq!(request.headers["authorization"], basic);
        let url = request.url.as_str();
        assert!(!url.contains("hunter2") && !url.contains("secret-ish") && !url.contains("SELECT"), "{url}");
        assert!(url.contains("readonly=2") == readonly && url.contains("max_threads=1"), "{url}");
        assert_eq!(url.contains("use_query_cache=0"), readonly, "{url}");
        let body = String::from_utf8_lossy(&request.body);
        assert!(!body.contains("hunter2") && !format!("{url} {body}").contains("b3BzOmh1bnRlcjLDqQ"));
    }
    assert!(!format!("{sql:?}").contains("hunter2"));
}

#[tokio::test]
async fn no_answer_brings_a_secret_into_an_error() {
    let server = MockServer::start().await;
    let refused = "Code: 57. DB::Exception: Table t with key 'hunter2' (HUNTER2) exists. (TABLE_ALREADY_EXISTS) (version 26.3.84.3)";
    let unnamed = "Code: 57. DB::Exception: Table t with key 'hunter2' (hunter2) (HUNTER2) exists";
    let broken = r#"{"meta":[{"name":"a","type":"String"}],"data":[["hunter2"]],"rows":1"#;
    let odd = r#"{"meta":"hunter2","data":"hunter2"}"#;
    let gateway = ResponseTemplate::new(502).set_body_string("cannot forward: SELECT 'hunter2'");
    let query = Query::new("SELECT 'hunter2', {a:String}").param("a", "hunter2");
    for (reply, expected) in [
        (
            ClickHouse(ResponseTemplate::new(500).set_body_string(refused)),
            "TABLE_ALREADY_EXISTS (what it said is left out",
        ),
        (ClickHouse(ResponseTemplate::new(500).set_body_string(unnamed)), "it refused the statement (what it said"),
        (ok(broken), "the answer is not complete (68 bytes) [query "),
        (ok(odd), "the answer is not complete (35 bytes) [query "),
        (ok(""), "the answer is empty [query "),
        (ClickHouse(gateway), "got HTTP status 502 Bad Gateway and no ClickHouse answer [query "),
    ] {
        server.reset().await;
        Mock::given(method("POST")).respond_with(reply).mount(&server).await;
        let sql = client(server.address().port());
        let secret = sql.query(&node("n", "127.0.0.1"), &query.clone().secret()).await.unwrap_err();
        assert!(secret.to_string().contains(expected), "{secret}");
        assert!(!format!("{secret} {secret:?}").to_lowercase().contains("hunter2"), "{secret:?}");
        let open = sql.query(&node("n", "127.0.0.1"), &query).await.unwrap_err();
        if !expected.starts_with("the answer") {
            assert!(open.to_string().contains("hunter2"), "{open}");
        }
        for (request, logged) in server.received_requests().await.unwrap().iter().zip([false, true]) {
            assert!(!request.url.as_str().contains("hunter2"), "{}", request.url);
            assert_eq!(request.url.as_str().contains("log_queries=0"), !logged, "{}", request.url);
        }
    }
}

#[tokio::test]
async fn the_database_is_named_only_when_one_was_chosen() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ok(ONE_ROW)).mount(&server).await;
    let login = Credentials::new("ops", None).unwrap();
    for login in [login.clone(), login.in_database("a&b=é").unwrap()] {
        let sql = DirectSql::plain(server.address().port(), login).unwrap();
        sql.query(&node("n", "127.0.0.1"), &Query::new("SELECT 1")).await.unwrap();
    }
    let named = |r: &Request| r.url.query_pairs().find(|(name, _)| name == "database").map(|(_, v)| v.into_owned());
    let named: Vec<_> = server.received_requests().await.unwrap().iter().map(named).collect();
    assert_eq!(named, [None, Some("a&b=é".into())]);
}

#[test]
fn a_user_that_http_would_cut_in_two_is_refused() {
    let error = DirectSql::plain(8123, Credentials::new("a:b", None).unwrap()).unwrap_err().to_string();
    assert!(error.contains("`a:b`") && error.contains("colon"), "{error}");
}

#[tokio::test]
async fn a_timeout_cancels_the_same_query_and_says_what_came_of_it() {
    for (reads, reply, expected) in [
        (true, None, "was told to cancel it"),
        (true, Some(ok("")), "it is no longer running"),
        (false, None, "was told to cancel it. It may have run in full or in part"),
        (false, Some(ok("")), "no longer running. It may have run in full or in part"),
        (false, Some(ClickHouse(ResponseTemplate::new(500))), "to cancel it. It may have run in full or in part"),
        (
            true,
            Some(ClickHouse(ResponseTemplate::new(500).set_body_string("Code: 785. DB::Exception: No query to kill."))),
            "it is no longer running",
        ),
        (true, Some(ClickHouse(ResponseTemplate::new(500))), "may still be running"),
    ] {
        let server = MockServer::start().await;
        let kill = Mock::given(body_string_contains("KILL QUERY"));
        match reply {
            Some(reply) => kill.respond_with(reply).mount(&server).await,
            None => {
                let echo = |r: &Request| {
                    ResponseTemplate::new(200)
                        .insert_header("X-ClickHouse-Query-Id", query_id(r))
                        .set_body_bytes(r.body.clone())
                };
                kill.respond_with(echo).mount(&server).await;
            }
        }
        let slow = ClickHouse(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)));
        Mock::given(method("POST")).respond_with(slow).mount(&server).await;

        let sql = client(server.address().port());
        let query = Query::new("SELECT 1").with_timeout(Duration::from_millis(200));
        let node = node("n", "127.0.0.1");
        let result = if reads { sql.query(&node, &query).await.map(drop) } else { sql.execute(&node, &query).await };
        let Err(Error::Timeout { what, .. }) = result else { panic!("{result:?}") };
        assert!(what.contains(expected), "{what}");
        assert_eq!(what.contains("look at the cluster before running it again"), !reads, "{what}");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        let kill = String::from_utf8_lossy(&requests[1].body);
        assert!(kill.contains(&format!("query_id = '{}'", query_id(&requests[0]))), "{kill}");
    }
}

#[tokio::test]
async fn only_clickhouse_can_say_that_it_worked() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<h1>It works!</h1>"))
        .mount(&server)
        .await;
    let error =
        message(client(server.address().port()).execute(&node("n", "127.0.0.1"), &Query::new("DROP TABLE t")).await);
    assert!(error.contains("no ClickHouse answer") && error.contains("It works!"), "{error}");
}

#[tokio::test]
async fn an_answer_that_is_not_clickhouses_is_shown_and_not_asked_for_again() {
    let server = MockServer::start().await;
    let moved = ResponseTemplate::new(307).insert_header("Location", "http://127.0.0.1:1/");
    for reply in [ResponseTemplate::new(502).set_body_string("bad gateway"), moved, ResponseTemplate::new(200)] {
        server.reset().await;
        Mock::given(method("POST")).respond_with(reply).expect(1).mount(&server).await;
        message(client(server.address().port()).query(&node("n", "127.0.0.1"), &Query::new("SELECT 1")).await);
        server.verify().await;
    }
}

/// Reads each request, writes `reply` with the request's id for `QUERY_ID`, and hangs up. Counts the
/// connections.
async fn hang_up_after(reply: &'static str) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let count = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&count);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            counted.fetch_add(1, Ordering::SeqCst);
            let mut request = [0; 65536];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]);
            let id = request.split_once("query_id=").unwrap().1.split(['&', ' ']).next().unwrap();
            stream.write_all(reply.replace("QUERY_ID", id).as_bytes()).await.unwrap();
        }
    });
    (port, count)
}

#[tokio::test]
async fn a_statement_the_server_may_have_seen_is_never_sent_again() {
    let (port, count) = hang_up_after("").await;
    let node = node("n", "127.0.0.1");
    let error = message(client(port).query(&node, &Query::new("SELECT 1")).await);
    assert!(error.contains("broke before the server answered"), "{error}");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let error = message(client(port).execute(&node, &Query::new("DROP TABLE t")).await);
    assert!(error.contains("may or may not have run"), "{error}");
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn an_answer_that_breaks_off_is_an_error() {
    let node = node("n", "127.0.0.1");
    // Broken inside a chunk, and between chunks where the text so far is a whole document.
    for reply in [
        "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: QUERY_ID\r\nTransfer-Encoding: chunked\r\n\r\nff\r\n{\"meta\":[],\"data\":[[1],",
        "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: QUERY_ID\r\nTransfer-Encoding: chunked\r\n\r\n16\r\n{\"meta\":[],\"data\":[] }\r\n",
    ] {
        let (port, _) = hang_up_after(reply).await;
        let error = message(client(port).query(&node, &Query::new("SELECT 1")).await);
        assert!(error.contains("broke off after"), "{error}");
        let error = message(client(port).execute(&node, &Query::new("DROP TABLE t")).await);
        assert!(error.contains("may or may not have run"), "{error}");
    }
}

#[tokio::test]
async fn a_read_waits_for_a_server_that_is_just_starting() {
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let node = node("n", "127.0.0.1");

    let started = Instant::now();
    let error = not_sent(client(address.port()).execute(&node, &Query::new("DROP TABLE t")).await);
    assert!(error.contains("cannot connect") && error.contains("refused"), "{error}");
    assert!(started.elapsed() < Duration::from_millis(150), "a write was tried again");

    let sql = client(address.port());
    let (rows, _server) = tokio::join!(async { sql.query(&node, &Query::new("SELECT 1")).await }, async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let listener = std::net::TcpListener::bind(address).unwrap();
        let server = MockServer::builder().listener(listener).start().await;
        Mock::given(method("POST")).respond_with(ok(ONE_ROW)).mount(&server).await;
        server
    });
    assert_eq!(rows.unwrap().rows.len(), 1);
}

#[tokio::test]
async fn nothing_is_sent_to_an_address_that_makes_no_sense() {
    for host in ["ch1/x", "ch1:80", "a@ch1", "", "ch 1", "ch1?x", "ch1#x"] {
        let error = not_sent(client(8123).query(&node("n", host), &Query::new("SELECT 1")).await);
        assert!(error.contains("is not a usable address"), "{host}: {error}");
    }
}

#[tokio::test]
async fn an_ipv6_address_is_an_address() {
    let Ok(listener) = std::net::TcpListener::bind("[::1]:0") else { return };
    let server = MockServer::builder().listener(listener).start().await;
    Mock::given(method("POST")).respond_with(ok(ONE_ROW)).mount(&server).await;
    client(server.address().port()).query(&node("n", "::1"), &Query::new("SELECT 1")).await.unwrap();
}

#[test]
fn a_ca_file_without_a_certificate_is_refused() {
    let credentials = Credentials::new("ops", None).unwrap();
    for pem in ["", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"] {
        let error = DirectSql::tls(8443, Some(pem.as_bytes()), credentials.clone()).err().unwrap().to_string();
        assert!(error.contains("`ca_file` in `access`"), "{pem}: {error}");
    }
}
