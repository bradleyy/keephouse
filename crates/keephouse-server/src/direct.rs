use std::net::Ipv6Addr;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt as _;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use reqwest::{Certificate, StatusCode, redirect};
use secrecy::ExposeSecret;
use url::{Host, Url};

use crate::credentials::Credentials;
use crate::reply;
use crate::statement::Statement;
use crate::transport::{self, Failure, Transport};

/// Runs SQL over a node's HTTP port, at [`Node::host`].
///
/// ClickHouse accepts parameters of up to 128 KiB each this way, and with them a statement of up to
/// 128 KiB. Settings travel in the URL and have to fit in 64 KiB together.
#[derive(Debug, Clone)]
pub struct DirectSql {
    http: reqwest::Client,
    scheme: &'static str,
    port: u16,
    credentials: Credentials,
}

impl DirectSql {
    /// Plain HTTP: anyone on the network path can read the password and every statement, the secret ones
    /// too. ClickHouse's usual port is 8123.
    ///
    /// # Errors
    /// When the HTTP client cannot be set up.
    pub fn plain(port: u16, credentials: Credentials) -> Result<Self> {
        Self::build("http", port, None, credentials)
    }

    /// HTTPS. ClickHouse's usual port is 8443. With `ca_pem`, one or more PEM certificates, only
    /// those are trusted; without it, the system's own.
    ///
    /// # Errors
    /// When `ca_pem` holds no usable certificate.
    pub fn tls(port: u16, ca_pem: Option<&[u8]>, credentials: Credentials) -> Result<Self> {
        Self::build("https", port, ca_pem, credentials)
    }

    fn build(scheme: &'static str, port: u16, ca_pem: Option<&[u8]>, credentials: Credentials) -> Result<Self> {
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[expect(deprecated, reason = "ring is the one provider of this workspace")]
            let ring = rustls::crypto::ring::default_provider();
            // An error means another thread was first, which is as good.
            let _ = ring.install_default();
        }
        if credentials.user.contains(':') {
            let user = &credentials.user;
            return Err(Error::Config(format!(
                "HTTP cannot carry the ClickHouse user `{user}`: its name holds a colon"
            )));
        }
        let mut builder = reqwest::Client::builder()
            // TLS included: a busy server needs a few seconds for it.
            .connect_timeout(Duration::from_secs(10))
            .http1_only()
            // Each request gets its own connection. A kept one may be closed by the server just as
            // it is used, and then nobody knows whether the statement ran.
            .pool_max_idle_per_host(0)
            // Node addresses are private: no proxy can reach them, and none should see a password.
            .no_proxy()
            .redirect(redirect::Policy::none());
        // The certificates are read in two steps, and either can fail.
        let unusable = |e: reqwest::Error| match ca_pem {
            Some(_) => ca_error(&format!("holds a certificate that cannot be read: {}", causes(e))),
            None => Error::Config(format!("HTTP client for ClickHouse: {}", causes(e))),
        };
        if let Some(pem) = ca_pem {
            let certificates = Certificate::from_pem_bundle(pem).map_err(unusable)?;
            if certificates.is_empty() {
                return Err(ca_error("holds no PEM certificate"));
            }
            builder = builder.tls_certs_only(certificates);
        }
        Ok(Self { http: builder.build().map_err(unusable)?, scheme, port, credentials })
    }

    fn request(&self, node: &Node, statement: &Statement) -> Result<reqwest::RequestBuilder, Failure> {
        let host = match node.host.parse::<Ipv6Addr>() {
            Ok(ip) => Ok(Host::Ipv6(ip)),
            Err(_) => Host::parse(&node.host),
        };
        let mut url = host
            .and_then(|host| Url::parse(&format!("{}://{host}:{}/", self.scheme, self.port)))
            .map_err(|e| Failure::Unsent(format!("`{}` is not a usable address: {e}", node.host)))?;
        url.query_pairs_mut().append_pair("query_id", &statement.id).extend_pairs(&statement.settings);
        if let Some(database) = &self.credentials.database {
            url.query_pairs_mut().append_pair("database", database);
        }
        // A profile can ask for progress in the headers. The server then says 200 before it knows how the statement
        // ends, and a change that failed looks like one that worked.
        url.query_pairs_mut().append_pair("send_progress_in_http_headers", "0");
        if statement.reads {
            // An error is easier to tell from rows outside the JSON document than inside it.
            url.query_pairs_mut().append_pair("http_write_exception_in_output_format", "0");
        } else {
            // Without this the status says 200 before the statement is done. A late error can then be a part of the
            // document that the statement prints, which nobody reads.
            url.query_pairs_mut().append_pair("wait_end_of_query", "1");
        }

        // Unlike a header of its own, this one keeps a space at the start or end of a password.
        let password = self.credentials.password.as_ref().map(ExposeSecret::expose_secret);
        let mut request = self.http.post(url).basic_auth(&self.credentials.user, password);
        if statement.reads {
            request = request.header("X-ClickHouse-Format", "JSONCompact");
        }
        Ok(if statement.params.is_empty() {
            request.body(statement.sql.clone())
        } else {
            request
                .header("Content-Type", format!("multipart/form-data; boundary={}", statement.id))
                .body(form(statement))
        })
    }

    async fn answer(&self, node: &Node, statement: &Statement) -> Result<Vec<u8>, Failure> {
        let response = self.request(node, statement)?.send().await.map_err(|e| {
            if e.is_builder() {
                Failure::Unsent(causes(e))
            } else if e.is_connect() {
                // The system has already repeated an attempt that timed out.
                Failure::Unreachable { retry: !e.is_timeout(), message: causes(e) }
            } else {
                Failure::unclear(format!("the connection broke before the server answered: {}", causes(e)))
            }
        })?;
        let status = response.status();
        // Another kind of server on this port may answer 200 to anything.
        let is_clickhouse =
            response.headers().get("X-ClickHouse-Query-Id").is_some_and(|id| id == statement.id.as_str());
        let mut body = Vec::new();
        let mut broken = None;
        let mut chunks = response.bytes_stream();
        while let Some(chunk) = chunks.next().await {
            match chunk {
                Ok(bytes) => body.extend_from_slice(&bytes),
                // The server also breaks the connection on purpose, after a late error.
                Err(e) => {
                    broken = Some(e);
                    break;
                }
            }
        }
        if status == StatusCode::OK && broken.is_none() && is_clickhouse {
            return Ok(body);
        }
        Err(reply::exception(&body).unwrap_or_else(|| match broken {
            Some(e) => Failure::unclear(format!("the answer broke off after {} bytes: {}", body.len(), causes(e))),
            None => {
                let text: String = String::from_utf8_lossy(&body).trim().chars().take(300).collect();
                let what = format!("got HTTP status {status} and no ClickHouse answer");
                Failure::Unclear { what, said: format!("{text:?}") }
            }
        }))
    }
}

/// The statement and its parameters as a form. In the URL they would have to fit in 64 KiB, and
/// would show up in access logs.
fn form(statement: &Statement) -> String {
    let mut form = String::new();
    let params = statement.params.iter().map(|(name, value)| (format!("param_{name}"), value));
    for (name, value) in params.chain([("query".into(), &statement.sql)]) {
        form += &format!("--{}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n", statement.id);
    }
    form + &format!("--{}--\r\n", statement.id)
}

fn ca_error(why: &str) -> Error {
    Error::Config(format!("the file that `ca_file` in `access` names {why}"))
}

/// The error and what caused it, without the URL.
fn causes(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

impl Transport for DirectSql {
    async fn send(&self, node: &Node, statement: &Statement) -> Result<Vec<u8>, Failure> {
        match tokio::time::timeout(statement.timeout, self.answer(node, statement)).await {
            Ok(answer) => answer,
            Err(_) => Err(Failure::TimedOut),
        }
    }
}

#[async_trait]
impl Sql for DirectSql {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        transport::query(self, node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        transport::execute(self, node, query).await
    }
}
