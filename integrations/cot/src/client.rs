//! ClickHouse in request handlers.

use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use cot::config::ProjectConfig;
use cot::http::Uri;
use cot::project::MiddlewareContext;
use cot::request::extractors::FromRequestHead;
use cot::request::{Request, RequestHead};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use keephouse_core::{Error, Result};
use rustls::pki_types::{CertificateDer, pem::PemObject as _};
use secrecy::ExposeSecret as _;
use tower::{Layer, Service};

use crate::settings::{Settings, from_config};
use crate::{APP, gate};

/// Gives a handler the project's ClickHouse client:
///
/// ```
/// use cot_keephouse::ClickHouse;
///
/// async fn views(ClickHouse(client): ClickHouse) -> cot::Result<String> {
///     let count: u64 = client.query("SELECT count() FROM page_view").fetch_one().await.map_err(cot::Error::internal)?;
///     Ok(count.to_string())
/// }
/// ```
///
/// Needs [`ClickHouseMiddleware`].
#[derive(Clone)]
pub struct ClickHouse(pub clickhouse::Client);

impl FromRequestHead for ClickHouse {
    async fn from_request_head(head: &RequestHead) -> cot::Result<Self> {
        let made: Option<Made> = head.extensions.get().cloned();
        let missing = || Err("add ClickHouseMiddleware to the project's middlewares".into());
        made.unwrap_or_else(missing).map_err(cot::Error::internal::<String>)
    }
}

/// Cot's `middlewares` cannot return an error, and it also runs for commands that need no ClickHouse, such as
/// `collect-static`. So an unusable section is an error of the handlers and gates that need it.
type Made = std::result::Result<ClickHouse, String>;

/// Makes the client once, from the `[clickhouse]` section, and tells the gates of
/// [`after_clickhouse!`](crate::after_clickhouse) where ClickHouse is.
///
/// ```
/// use cot::project::{MiddlewareContext, RootHandler, RootHandlerBuilder};
/// use cot_keephouse::ClickHouseMiddleware;
///
/// struct Shop;
///
/// impl cot::Project for Shop {
///     fn middlewares(&self, handler: RootHandlerBuilder, context: &MiddlewareContext) -> RootHandler {
///         handler.main_handler_middleware(ClickHouseMiddleware::from_context(context)).build()
///     }
/// }
/// ```
#[derive(Clone)]
pub struct ClickHouseMiddleware(Made);

impl ClickHouseMiddleware {
    /// Prints an error if the section is not usable, because Cot's `middlewares` cannot stop the server.
    #[must_use]
    pub fn from_context(context: &MiddlewareContext) -> Self {
        let settings = from_config(context.config());
        let client = settings.as_ref().map_err(ToString::to_string).and_then(|s| build(s).map_err(|e| e.to_string()));
        if let Err(error) = &client {
            APP.warn(&format!("error: {error}"));
        }
        gate::configure(settings.map_err(|e| e.to_string()));
        Self(client.map(ClickHouse))
    }
}

/// The same client for code that runs outside of a request.
///
/// It uses the first of the configured `urls` only, so put a load balancer there if you have one.
///
/// # Errors
/// When the `[clickhouse]` section is not usable.
pub fn client(config: &ProjectConfig) -> cot::Result<clickhouse::Client> {
    from_config(config).and_then(|settings| build(&settings)).map_err(cot::Error::internal)
}

pub(crate) fn build(settings: &Settings) -> Result<clickhouse::Client> {
    let wrong = |what: String| Error::Config(format!("[clickhouse] {what}"));
    // What the commands refuse, a server must not use either.
    settings.target()?;
    let password = settings.password.as_ref().map(|p| p.expose_secret());
    // The client puts both into HTTP headers as they are. The migrations can take any, so this has to be said.
    if !is_plain(&settings.user) || !password.is_none_or(is_plain) {
        return Err(wrong(
            "user or password has something that the client for handlers cannot send: use ASCII, and no space at the \
             start or end"
                .into(),
        ));
    }
    let client = match settings.ca()? {
        Some(pem) => trusting(&pem).map_err(|e| wrong(format!("ca_file is not usable: {e}")))?,
        None => clickhouse::Client::default(),
    };
    let client =
        client.with_url(address(&settings.urls[0])).with_user(&settings.user).with_database(&settings.database);
    Ok(match password {
        Some(password) => client.with_password(password),
        None => client,
    })
}

fn is_plain(text: &str) -> bool {
    text.trim_matches(' ') == text && text.bytes().all(|b| b == b' ' || b.is_ascii_graphic())
}

/// Without a port it means ClickHouse's own, as it does for the migrations, and not port 80.
fn address(url: &str) -> String {
    let has_port = url.parse::<Uri>().is_ok_and(|uri| uri.port().is_some());
    let port = if url.starts_with("https:") { 8443 } else { 8123 };
    if has_port { url.to_owned() } else { format!("{}:{port}", url.trim_end_matches('/')) }
}

/// The client's own HTTP client, except that it trusts these certificates and no others.
#[expect(deprecated, reason = "rustls prefers aws-lc for its post-quantum key exchange; this project uses ring only")]
fn trusting(pem: &[u8]) -> std::result::Result<clickhouse::Client, Box<dyn std::error::Error + Send + Sync>> {
    let mut roots = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(pem) {
        roots.add(certificate?)?;
    }
    if roots.is_empty() {
        return Err("it holds no certificate".into());
    }
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut tcp = HttpConnector::new();
    tcp.enforce_http(false);
    tcp.set_keepalive(Some(Duration::from_secs(60)));
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_or_http()
        .enable_http1()
        .wrap_connector(tcp);
    let http = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        // Shorter than the server's keep_alive_timeout, or a request meets a connection that is just being closed.
        .pool_idle_timeout(Duration::from_secs(2))
        .build(connector);
    Ok(clickhouse::Client::with_http_client(http))
}

impl<S> Layer<S> for ClickHouseMiddleware {
    type Service = WithClient<S>;

    fn layer(&self, inner: S) -> Self::Service {
        WithClient { inner, client: self.0.clone() }
    }
}

/// What [`ClickHouseMiddleware`] makes of a handler.
#[derive(Clone)]
pub struct WithClient<S> {
    inner: S,
    client: Made,
}

impl<S: Service<Request>> Service<Request> for WithClient<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<std::result::Result<(), S::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, mut request: Request) -> S::Future {
        request.extensions_mut().insert(self.client.clone());
        self.inner.call(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(url: &str, section: &str) -> cot::Result<clickhouse::Client> {
        client(&ProjectConfig::from_toml(&format!("[clickhouse]\nurls = [{url:?}]\n{section}")).unwrap())
    }

    fn built(section: &str) -> cot::Result<clickhouse::Client> {
        at("http://a", section)
    }

    #[test]
    fn an_address_that_the_commands_refuse_is_not_used_and_not_repeated() {
        for url in ["http://a/?user=u&password=hunter2", "http://a/x", "a:8123", "ftp://a"] {
            let error = at(url, "").map(|_| ()).unwrap_err().to_string();
            assert!(error.contains("address") && !error.contains("hunter2"), "{url}: {error}");
        }
    }

    #[test]
    fn an_address_without_a_port_means_that_of_clickhouse() {
        for (url, expected) in [
            ("http://a", "http://a:8123"),
            ("https://a/", "https://a:8443"),
            ("http://[::1]", "http://[::1]:8123"),
            ("http://a:80", "http://a:80"),
            ("https://a:1", "https://a:1"),
        ] {
            assert_eq!(address(url), expected);
        }
    }

    #[test]
    fn a_handler_without_the_middleware_is_told_what_to_add() {
        let (head, ()) = cot::http::Request::new(()).into_parts();
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let error = runtime.block_on(ClickHouse::from_request_head(&head)).err().unwrap().to_string();
        assert!(error.contains("add ClickHouseMiddleware to the project's middlewares"), "{error}");
    }

    #[test]
    fn what_the_client_could_not_send_is_refused_at_once() {
        assert!(built("user = \"shop\"").is_ok());
        assert!(built("user = \"jürgen\"").is_err());
        assert!(is_plain("a b!~") && !is_plain("a\tb") && !is_plain("é"));
        // HTTP drops spaces at both ends of a header, so the server would see another password.
        assert!(!is_plain("a ") && !is_plain(" a") && is_plain(""));
    }

    #[test]
    fn a_ca_file_has_to_hold_a_certificate() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "nothing").unwrap();
        for path in [file.path().to_str().unwrap(), "/no/such/file"] {
            assert!(built(&format!("ca_file = {path:?}")).is_err(), "{path}");
        }
    }
}
