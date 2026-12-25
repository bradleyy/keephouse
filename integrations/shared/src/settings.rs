//! Where ClickHouse is, as the project's configuration and the environment say it.

use std::fmt;
use std::path::PathBuf;

use keephouse_core::{Error, Result};
use keephouse_migrate::cluster::Target;
use keephouse_migrate::connect::by_address;
use keephouse_server::Credentials;
use secrecy::SecretString;
use serde::Deserialize;
use toml::{Table, Value};

pub const URL: &str = "CLICKHOUSE_URL";
pub const USER: &str = "CLICKHOUSE_USER";
pub const PASSWORD: &str = "CLICKHOUSE_PASSWORD";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(default)]
    pub urls: Vec<String>,
    #[serde(default = "default")]
    pub user: String,
    #[serde(default = "default")]
    pub database: String,
    pub cluster: Option<String>,
    #[serde(default = "folder")]
    pub migrations: PathBuf,
    pub(crate) ca_file: Option<PathBuf>,
    pub(crate) password_file: Option<PathBuf>,
    #[serde(skip)]
    pub password: Option<SecretString>,
    /// Where they stand, for messages.
    #[serde(skip)]
    pub(crate) place: String,
}

/// People put a password into the wrong key now and then, so this shows none of them.
impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings").field("database", &self.database).finish_non_exhaustive()
    }
}

fn default() -> String {
    "default".into()
}

fn folder() -> PathBuf {
    "clickhouse".into()
}

/// A variable of the environment.
///
/// # Errors
/// When it is no text.
pub fn variable(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Config(format!("{name} is not valid UTF-8"))),
    }
}

fn wrong(place: &str, what: impl fmt::Display) -> Error {
    Error::Config(format!("{place} {what}"))
}

/// The address itself is not repeated: it may hold a password. ClickHouse takes one after the port too.
fn without_password(urls: &[String], place: &str) -> Result<()> {
    if urls.iter().all(|url| !url.contains('@') && !url.contains("password=")) {
        return Ok(());
    }
    let what = format!(
        "has an address that holds a user or password. The user belongs into `user` or {USER}, and the password into \
         {PASSWORD} or a password_file"
    );
    Err(wrong(place, what))
}

/// Not repeated either, and every error of a server would show it: `shop:secret` is no user.
fn usable(user: &str, place: &str) -> Result<()> {
    if !user.contains(|c: char| c == ':' || c.is_control()) {
        return Ok(());
    }
    let what = format!(
        "has a user with a `:` or a control character in it. A password belongs into {PASSWORD} or a password_file"
    );
    Err(wrong(place, what))
}

impl Settings {
    /// `all` is what stands at `place`.
    ///
    /// # Errors
    /// What is wrong with it. No message repeats a value, because any may hold a password.
    pub fn parse(all: Table, place: &str) -> Result<Self> {
        if all.contains_key("password") {
            let what = format!(
                "holds a password, and configuration ends up in many places. Use {PASSWORD} or a password_file instead"
            );
            return Err(wrong(place, what));
        }
        let is_list = |urls: &Value| urls.as_array().is_some_and(|urls| urls.iter().all(Value::is_str));
        if !all.get("urls").is_none_or(is_list) {
            return Err(wrong(place, "has urls that are no list of texts: urls = [\"http://localhost:8123\"]"));
        }
        let no_text = all.iter().find(|(key, value)| *key != "urls" && !value.is_str()).map(|(key, _)| key.clone());
        let parsed = Value::Table(all).try_into();
        let settings: Self = parsed.map_err(|error: toml::de::Error| match (error.message(), no_text) {
            (message, Some(key)) if !message.starts_with("unknown field") => {
                wrong(place, format!("has a {key} that is no text. Write it as {key} = \"...\""))
            }
            (message, _) => wrong(place, format!("is not usable: {message}")),
        })?;
        // Here too, because the environment may win over these, and the password would stay where it is.
        without_password(&settings.urls, place)?;
        usable(&settings.user, place)?;
        Ok(Self { place: place.to_owned(), ..settings })
    }

    /// What `env` says wins.
    ///
    /// # Errors
    /// When they are not complete then, or hold a password in the wrong place.
    pub fn with(mut self, env: impl Fn(&str) -> Result<Option<String>>) -> Result<Self> {
        if let Some(urls) = env(URL)? {
            self.urls = urls.split(',').map(|url| url.trim().to_owned()).collect();
            without_password(&self.urls, URL)?;
        }
        if self.urls.is_empty() {
            return Err(self.wrong(format!("has no urls, and {URL} is not set")));
        }
        if let Some(user) = env(USER)? {
            usable(&user, USER)?;
            self.user = user;
        }
        self.password = match (env(PASSWORD)?, &self.password_file) {
            (Some(password), _) => Some(password.into()),
            (None, Some(path)) => {
                // Not even the path: somebody may have taken it for the place of the password.
                let text = std::fs::read_to_string(path)
                    .map_err(|e| self.wrong(format!("names a password_file that cannot be read: {e}")))?;
                Some(text.trim_end_matches(['\r', '\n']).into())
            }
            (None, None) => None,
        };
        Ok(self)
    }

    fn wrong(&self, what: impl fmt::Display) -> Error {
        wrong(&self.place, what)
    }

    /// The certificates to trust instead of the system's.
    ///
    /// # Errors
    /// When the file cannot be read.
    pub fn ca(&self) -> Result<Option<Vec<u8>>> {
        let Some(path) = &self.ca_file else { return Ok(None) };
        let read = std::fs::read(path).map(Some);
        read.map_err(|e| self.wrong(format!("names the ca_file {}, which cannot be read: {e}", path.display())))
    }

    /// # Errors
    /// When an address, the certificates or the credentials are not usable.
    pub fn target(&self) -> Result<Target> {
        let credentials = Credentials::new(&self.user, self.password.clone())?.in_database(&self.database)?;
        by_address(&self.urls, self.cluster.clone(), self.ca()?.as_deref(), &credentials)
    }
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret as _;

    use super::*;

    fn read(text: &str, env: &[(&str, &str)]) -> Result<Settings> {
        let env = |name: &str| Ok(env.iter().find(|(n, _)| *n == name).map(|(_, value)| (*value).to_owned()));
        Settings::parse(text.parse().unwrap(), "here")?.with(env)
    }

    #[test]
    fn the_defaults_and_what_wins_over_the_file() {
        let text = "urls = [\"http://a\"]\nuser = \"shop\"";
        let file = read(text, &[]).unwrap();
        assert_eq!((file.user.as_str(), file.database.as_str()), ("shop", "default"));
        assert_eq!(file.migrations, PathBuf::from("clickhouse"));
        assert!(file.password.is_none());

        let env = [(URL, "https://b, https://c"), (USER, "migrator"), (PASSWORD, "hunter2")];
        let both = read(text, &env).unwrap();
        assert_eq!(both.urls, ["https://b", "https://c"]);
        assert_eq!(both.user, "migrator");
        assert_eq!(both.password.unwrap().expose_secret(), "hunter2");
        assert!(read("", &[(URL, "http://a")]).is_ok());
    }

    #[test]
    fn a_password_in_the_wrong_place_is_refused_and_not_repeated() {
        let error = |text: &str, env: &[(&str, &str)]| {
            let error = read(text, env).unwrap_err().to_string();
            assert!(!error.contains("hunter2"), "{error}");
            error
        };
        for text in [
            "urls = [\"http://a\"]\npassword = \"hunter2\"",
            "urls = [\"http://a\", \"http://shop:hunter2@b\"]",
            "urls = [\"http://a/?user=shop&password=hunter2\"]",
            "urls = [\"http://a\"]\nuser = \"shop:hunter2\"",
            "urls = [\"http://a\"]\nuser = \"shop\\nhunter2\"",
        ] {
            assert!(error(text, &[]).contains(PASSWORD));
            // The environment wins, and the file still holds the password.
            assert!(error(text, &[(URL, "http://c"), (USER, "shop")]).contains(": here "));
        }
        for (name, value) in [(URL, "http://shop:hunter2@b"), (URL, "http://a?password=hunter2"), (USER, "a:hunter2")] {
            let error = error("urls = [\"http://a\"]", &[(name, value)]);
            assert!(error.contains(&format!(": {name} has a")), "{error}");
        }
        // The parser's own message would repeat the value.
        for urls in ["\"http://shop:hunter2@b\"", "[[\"http://shop:hunter2@b\"]]", "{ a = \"http://shop:hunter2@b\" }"]
        {
            assert!(error(&format!("urls = {urls}"), &[]).contains("urls = ["));
        }
        // A password that somebody wrote into the key for its file is not the name of one.
        let error = error("urls = [\"http://a\"]\npassword_file = \"hunter2\"", &[]);
        assert!(error.contains("password_file that cannot be read"), "{error}");
    }

    #[test]
    fn a_value_that_is_no_text_is_named_and_not_repeated() {
        for (key, value) in [("password_file", "12345678"), ("user", "[\"12345678\"]"), ("ca_file", "{ a = 12345678 }")]
        {
            let error = read(&format!("urls = [\"http://a\"]\n{key} = {value}"), &[]).unwrap_err().to_string();
            assert!(error.contains(&format!("has a {key} that is no text")) && !error.contains("12345678"), "{error}");
        }
        let error = read("urls = [\"http://a\"]\nclustr = 12345678", &[]).unwrap_err().to_string();
        assert!(error.contains("unknown field `clustr`") && !error.contains("12345678"), "{error}");
    }

    #[test]
    fn a_password_file_loses_its_line_break_and_debug_shows_nothing() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "hunter2\r\n").unwrap();
        let text = format!("urls = [\"http://a\"]\nuser = \"shop\"\npassword_file = {:?}", file.path());
        let settings = read(&text, &[]).unwrap();
        assert_eq!(format!("{settings:?}"), "Settings { database: \"default\", .. }");
        assert_eq!(settings.password.unwrap().expose_secret(), "hunter2");
        assert_eq!(read(&text, &[(PASSWORD, "x")]).unwrap().password.unwrap().expose_secret(), "x");
    }

    #[test]
    fn settings_that_say_nothing_or_something_unknown_are_refused() {
        for text in ["", "urls = []", "urls = [\"http://a\"]\nclustr = \"x\""] {
            assert!(read(text, &[]).is_err(), "{text}");
        }
    }
}
