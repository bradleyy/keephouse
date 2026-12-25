//! `config/clickhouse.toml`: where ClickHouse is.
//!
//! It is a file of its own because rustango warns about a section that it does not know, and refuses to start with one
//! when `RUSTANGO_CONFIG_STRICT` is set.

use std::path::{Path, PathBuf};

use keephouse_app::settings::{self, variable};
use keephouse_core::{Error, Refusal, Result};
use toml::{Table, Value};

const FILE: &str = "config/clickhouse.toml";

/// The key that is ours alone.
const THEIRS: &str = "rustango_migrations";

/// Stands for the slug of a tenant in the name of the database.
const TENANT: &str = "{tenant}";

#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub clickhouse: settings::Settings,
    /// Where rustango's own are. rustango does not tell a command what the program gave to `migrations_dir`.
    pub rustango_migrations: PathBuf,
}

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Config(format!("{FILE} {what}"))
}

/// `text` for the tenant `slug`. A slug never holds `_`, so two tenants cannot end up with one name.
pub(crate) fn for_tenant(text: &str, slug: &str) -> String {
    text.replace(TENANT, &slug.replace('-', "_"))
}

impl Settings {
    /// What the file says for this tier, and the environment, which wins.
    ///
    /// # Errors
    /// When there is no usable file. One that is missing is no empty one: in a deployment it was forgotten.
    pub fn load() -> Result<Self> {
        let text = std::fs::read_to_string(Path::new(FILE)).map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => wrong("is missing. Write it with urls = [\"http://localhost:8123\"]"),
            _ => wrong(format!("cannot be read: {error}")),
        })?;
        Self::read(&text, &rustango::config::Settings::current_env_tier(), variable)
    }

    fn read(text: &str, tier: &str, env: impl Fn(&str) -> Result<Option<String>>) -> Result<Self> {
        // The error itself would show the line, which may hold a password.
        let mut common: Table = text.parse().map_err(|error: toml::de::Error| {
            let line = error.span().map_or(1, |span| 1 + text[..span.start].matches('\n').count());
            wrong(format!("is no TOML from line {line} on: {}", error.message()))
        })?;
        let names: Vec<String> = common.iter().filter(|(_, value)| value.is_table()).map(|(k, _)| k.clone()).collect();
        let sections: Vec<(String, Value)> =
            names.into_iter().filter_map(|name| common.remove(&name).map(|section| (name, section))).collect();
        let mut settings = Self::parse(common.clone(), FILE)?;
        for (name, section) in sections {
            // rustango knows its tiers in small letters only, so another section would never count.
            let known = name.to_lowercase();
            if known == "production" {
                return Err(wrong(format!("has a section [{name}]. rustango calls that tier prod, so write [prod]")));
            }
            if known != name {
                return Err(wrong(format!(
                    "has a section [{name}]. rustango writes its tiers in small letters, so write [{known}]"
                )));
            }
            let mut all = common.clone();
            all.extend(section.as_table().cloned().unwrap_or_default());
            // Those of other tiers are read too, so that a mistake in them shows up before they are needed.
            let theirs = Self::parse(all, &format!("{FILE} [{name}]"))?;
            if name == tier {
                settings = theirs;
            }
        }
        Ok(Self { clickhouse: settings.clickhouse.with(env)?, ..settings })
    }

    /// `place` is the file, and the section if it is not above all of them.
    fn parse(mut all: Table, place: &str) -> Result<Self> {
        let rustango_migrations = match all.remove(THEIRS) {
            None => "migrations".into(),
            Some(Value::String(path)) => path.into(),
            Some(_) => {
                let what = format!("has a {THEIRS} that is no text. Write it as {THEIRS} = \"...\"");
                return Err(Error::Config(format!("{place} {what}")));
            }
        };
        Ok(Self { clickhouse: settings::Settings::parse(all, place)?, rustango_migrations })
    }

    /// Whether each tenant has a database of its own.
    pub fn is_per_tenant(&self) -> bool {
        self.clickhouse.database.contains(TENANT)
    }

    /// The settings for the tenant `slug`, or for a run without one. `has_tenants` is about the whole project.
    ///
    /// # Errors
    /// [`Error::Refused`] when it is not clear which database is meant.
    pub fn of(self, slug: Option<&str>, has_tenants: bool) -> Result<settings::Settings> {
        let mut settings = self.clickhouse;
        let database = settings.database.clone();
        let refuse = |rule: &str, reason: String, fix: &str| Err(Refusal::new(rule, reason).with_fix(fix).into());
        match (slug, database.contains(TENANT)) {
            (None, false) => Ok(settings),
            (Some(slug), true) => {
                settings.database = for_tenant(&database, slug);
                Ok(settings)
            }
            (None, true) if !has_tenants => refuse(
                "no-tenants",
                format!("the database `{database}` is for tenants, and this project has none"),
                "Write a name without {tenant}",
            ),
            (None, true) => refuse(
                "which-tenant",
                format!("each tenant has a ClickHouse database of its own: `{database}`"),
                "Say which one with --tenant SLUG, or --all-tenants",
            ),
            (Some(slug), false) => refuse(
                "shared-by-tenants",
                format!("all tenants share the ClickHouse database `{database}`, so there is none of {slug}"),
                "Leave --tenant and --all-tenants out. For one database each, put {tenant} into its name",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use keephouse_app::settings::{PASSWORD, URL, USER};

    use super::*;

    fn read_as(tier: &str, text: &str, env: &[(&str, &str)]) -> Result<Settings> {
        Settings::read(text, tier, |name| {
            Ok(env.iter().find(|(n, _)| *n == name).map(|(_, value)| (*value).to_owned()))
        })
    }

    fn read(text: &str, env: &[(&str, &str)]) -> Result<Settings> {
        read_as("dev", text, env)
    }

    #[test]
    fn it_has_a_key_of_its_own_and_the_environment_wins() {
        let text = "urls = [\"http://a\"]\nuser = \"shop\"";
        let settings = read(text, &[(URL, "https://b"), (USER, "migrator")]).unwrap();
        assert_eq!(
            (settings.clickhouse.urls[0].as_str(), settings.clickhouse.user.as_str()),
            ("https://b", "migrator")
        );
        assert_eq!(settings.rustango_migrations, PathBuf::from("migrations"));
        let settings = read(&format!("{text}\nrustango_migrations = \"db\""), &[]).unwrap();
        assert_eq!(settings.rustango_migrations, PathBuf::from("db"));
        let error = read(&format!("{text}\nrustango_migrations = 5"), &[]).unwrap_err().to_string();
        assert!(error.contains("has a rustango_migrations that is no text"), "{error}");
        assert!(read("", &[(URL, "http://a")]).is_ok());
    }

    #[test]
    fn a_section_is_for_its_tier() {
        let text = "urls = [\"http://a\"]\ndatabase = \"shop\"\n[prod]\nurls = [\"https://b\"]\ncluster = \"main\"";
        let dev = read(text, &[]).unwrap().clickhouse;
        assert_eq!((dev.urls[0].as_str(), dev.cluster), ("http://a", None));
        let prod = read_as("prod", text, &[]).unwrap().clickhouse;
        assert_eq!((prod.urls[0].as_str(), prod.cluster.as_deref()), ("https://b", Some("main")));
        assert_eq!(prod.database, "shop", "what the section does not say is taken from above");

        let error = |text: &str| read(text, &[]).unwrap_err().to_string();
        let found = error("urls = [\"http://a\"]\n[prod]\nclustr = \"main\"");
        assert!(found.contains("[prod]") && found.contains("clustr"), "a mistake shows in every tier: {found}");
        for (name, right) in [("production", "prod"), ("PRODUCTION", "prod"), ("Prod", "prod"), ("Staging", "staging")]
        {
            let found = error(&format!("urls = [\"http://a\"]\n[{name}]\ncluster = \"main\""));
            assert!(found.contains(&format!("write [{right}]")), "{name}: {found}");
        }
    }

    #[test]
    fn a_password_in_the_file_is_refused_and_no_message_repeats_it() {
        for text in [
            "urls = [\"http://a\"]\npassword = \"hunter2\"",
            "urls = [\"http://a\"]\n[prod]\npassword = \"hunter2\"",
            "urls = [\"http://a\"]\npassword = hunter2",
            "urls = [\"http://a\", \"http://shop:hunter2@b\"]",
            "urls = \"http://shop:hunter2@b\"",
            "urls = [[\"http://shop:hunter2@b\"]]",
            "urls = [\"http://a\"]\n[prod]\nuser = \"shop:hunter2\"",
            "urls = [\"http://a\"]\npassword_file = \"hunter2\"",
        ] {
            let error = read(text, &[]).unwrap_err().to_string();
            assert!(!error.contains("hunter2"), "{error}");
            // It says where the password belongs, unless the line is no TOML at all.
            assert!(!text.contains("password = \"") || error.contains("Use CLICKHOUSE_PASSWORD"), "{error}");
        }
        // It stays in the file even where nobody reads it.
        for text in ["urls = [\"http://shop:hunter2@b\"]", "[prod]\nurls = [\"http://shop:hunter2@b\"]"] {
            let error = read(text, &[(URL, "http://a")]).unwrap_err().to_string();
            assert!(error.contains(PASSWORD) && !error.contains("hunter2"), "{error}");
        }
        let error = read("urls = [\"http://a\"]", &[(URL, "http://shop:hunter2@b")]).unwrap_err().to_string();
        assert!(error.contains(PASSWORD) && !error.contains("hunter2"), "{error}");
        let broken = read("urls = [\"http://a\"]\n\nuser = shop", &[]).unwrap_err().to_string();
        assert!(broken.contains("from line 3 on"), "{broken}");
    }

    #[test]
    fn a_file_that_says_nothing_or_something_unknown_is_refused() {
        for text in ["", "urls = []", "urls = [\"http://a\"]\nclustr = \"x\"", "urls = [\"http://a\"]\nuser = 5"] {
            assert!(read(text, &[]).is_err(), "{text}");
        }
    }

    #[test]
    fn each_tenant_has_its_database_or_all_share_one() {
        let of = |database: &str, slug: Option<&str>, has_tenants| {
            let settings = read(&format!("urls = [\"http://a\"]\ndatabase = \"{database}\""), &[]).unwrap();
            settings.of(slug, has_tenants).map(|settings| settings.database).map_err(|error| match error {
                Error::Refused(refusals) => refusals[0].rule.clone(),
                other => panic!("{other}"),
            })
        };
        assert_eq!(of("shop", None, false).as_deref(), Ok("shop"));
        assert_eq!(of("shop_{tenant}", Some("big-co"), true).as_deref(), Ok("shop_big_co"));
        assert_eq!(of("shop_{tenant}", None, true).unwrap_err(), "which-tenant");
        assert_eq!(of("shop_{tenant}", None, false).unwrap_err(), "no-tenants");
        assert_eq!(of("shop", Some("acme"), true).unwrap_err(), "shared-by-tenants");
    }
}
