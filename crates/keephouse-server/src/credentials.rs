use keephouse_core::{Error, Result};
use secrecy::{ExposeSecret, SecretString};

/// `clickhouse-client` cuts off the rest when it asks for a password.
const MAX_PASSWORD: usize = 999;

/// The ClickHouse user to run as, and the database to start in. `Debug` does not show the password.
#[derive(Debug, Clone)]
pub struct Credentials {
    pub(crate) user: String,
    pub(crate) password: Option<SecretString>,
    pub(crate) database: Option<String>,
}

impl Credentials {
    /// Without a password, [`crate::ExecSql`] uses whatever the node's own client configuration
    /// holds, which keeps the password on the node. `default` without a password is whom it runs as
    /// when nobody chose a user: the account that keephouse-bootstrap made on the node, if there is one.
    ///
    /// # Errors
    /// When the user or password holds a control character, such as the line break at the end of a
    /// file. Neither every HTTP header nor `clickhouse-client` carries those unchanged. Also when the
    /// password is longer than 999 bytes, the most that `clickhouse-client` reads.
    pub fn new(user: impl Into<String>, password: Option<SecretString>) -> Result<Self> {
        let user = user.into();
        if user.is_empty() || user.contains(char::is_control) {
            return Err(Error::Config(format!("{user:?} is not a usable ClickHouse user name")));
        }
        if password.as_ref().is_some_and(|p| p.expose_secret().contains(char::is_control)) {
            return Err(Error::Config(format!(
                "the password of ClickHouse user `{user}` holds a control character; check for a line break at its end"
            )));
        }
        if password.as_ref().is_some_and(|p| p.expose_secret().len() > MAX_PASSWORD) {
            return Err(Error::Config(format!(
                "the password of ClickHouse user `{user}` is longer than {MAX_PASSWORD} bytes, which is all that \
                 clickhouse-client reads"
            )));
        }
        Ok(Self { user, password, database: None })
    }

    /// Where names without a database belong. Without this it is the default database of the user,
    /// which is `default` unless its profile says otherwise.
    ///
    /// Every statement fails with ClickHouse's error 81 while the database does not exist, the one
    /// that would create it included.
    ///
    /// # Errors
    /// When the name is empty, which would silently mean the user's default, or holds a control
    /// character.
    pub fn in_database(mut self, name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if name.is_empty() || name.contains(char::is_control) {
            return Err(Error::Config(format!("{name:?} is not a usable ClickHouse database name")));
        }
        self.database = Some(name);
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_password_shows_nowhere() {
        let credentials = Credentials::new("ops", Some("hunter2".into())).unwrap();
        assert!(!format!("{credentials:?}").contains("hunter2"));
        let error = Credentials::new("ops", Some("hunter2\n".into())).unwrap_err();
        assert!(!format!("{error} {error:?}").contains("hunter2"));
        assert!(Credentials::new("a\nb", None).is_err());
        assert!(Credentials::new("ops", Some("x".repeat(999).into())).is_ok());
        assert!(Credentials::new("ops", Some("x".repeat(1000).into())).is_err());
    }

    #[test]
    fn a_database_without_a_name_is_not_the_default_one() {
        for name in ["", "a\nb"] {
            assert!(Credentials::new("ops", None).unwrap().in_database(name).is_err(), "{name:?}");
        }
    }
}
