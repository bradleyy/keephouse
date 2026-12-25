//! The `[clickhouse]` section of the project's configuration.

use cot::config::ProjectConfig;
pub(crate) use keephouse_app::settings::Settings;
use keephouse_app::settings::variable;
#[cfg(feature = "test")]
use keephouse_app::settings::{URL, USER};
use keephouse_core::{Error, Result};

const SECTION: &str = "[clickhouse]";

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Config(format!("{SECTION} {what}"))
}

/// # Errors
/// When there is no usable `[clickhouse]` section.
pub(crate) fn from_config(config: &ProjectConfig) -> Result<Settings> {
    section(config)?.with(variable)
}

/// For a test, which must not end up on the server that the environment happens to name.
///
/// # Errors
/// Also when the environment wins over what `config` says.
#[cfg(feature = "test")]
pub(crate) fn from_test_config(config: &ProjectConfig) -> Result<Settings> {
    undisputed(config, variable)
}

#[cfg(feature = "test")]
fn undisputed(config: &ProjectConfig, env: impl Fn(&str) -> Result<Option<String>>) -> Result<Settings> {
    let written = section(config)?;
    let settings = written.clone().with(env)?;
    // Without urls the section leaves it to the environment.
    let differs = [(URL, written.urls != settings.urls), (USER, written.user != settings.user)];
    match differs.iter().find(|(_, differs)| *differs && !written.urls.is_empty()) {
        None => Ok(settings),
        Some((name, _)) => Err(wrong(format!(
            "of this test says something else than {name}, which wins, so the test would run on another server. \
             Unset {name} for tests, or leave urls and user out of the section"
        ))),
    }
}

/// What the configuration itself says.
fn section(config: &ProjectConfig) -> Result<Settings> {
    // It would never count, and nobody would say so if there is a right one beside it.
    if let Some(name) = config.extra.keys().find(|name| *name != "clickhouse" && name.to_lowercase() == "clickhouse") {
        return Err(Error::Config(format!("the project's configuration has a [{name}]. Write it as {SECTION}")));
    }
    let section = config.extra.get("clickhouse").ok_or_else(|| {
        wrong("is missing from the project's configuration. Add it with urls = [\"http://localhost:8123\"]")
    })?;
    let Some(all) = section.as_table() else {
        return Err(wrong("is no section. Write [clickhouse] in a line of its own, and urls below it"));
    };
    Settings::parse(all.clone(), SECTION)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Settings> {
        section(&ProjectConfig::from_toml(text).unwrap())
    }

    #[test]
    fn a_password_that_cot_would_show_on_its_debug_pages_is_refused_and_not_repeated() {
        for section in [
            "[clickhouse]\nurls = [\"http://a\"]\npassword = \"hunter2\"",
            "[clickhouse]\nurls = [\"http://a\", \"http://shop:hunter2@b\"]",
            "[clickhouse]\nurls = [\"http://a\"]\nuser = \"shop:hunter2\"",
            "clickhouse = \"http://shop:hunter2@b\"",
            "clickhouse = [\"http://shop:hunter2@b\"]",
        ] {
            let error = read(section).unwrap_err().to_string();
            assert!(error.contains("[clickhouse] ") && !error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn a_section_that_is_missing_or_would_never_count_is_refused() {
        assert!(read("").unwrap_err().to_string().contains("[clickhouse] is missing"));
        for text in ["[ClickHouse]\nurls = [\"http://a\"]", "[clickhouse]\nurls = [\"http://a\"]\n[CLICKHOUSE]"] {
            let error = read(text).unwrap_err().to_string();
            assert!(error.contains("Write it as [clickhouse]"), "{error}");
        }
    }

    #[cfg(feature = "test")]
    #[test]
    fn a_test_does_not_follow_the_environment_to_another_server() {
        let test = |section: &str, env: &[(&str, &str)]| {
            let config = ProjectConfig::from_toml(&format!("[clickhouse]\n{section}")).unwrap();
            let env = |name: &str| Ok(env.iter().find(|(n, _)| *n == name).map(|(_, value)| (*value).to_owned()));
            undisputed(&config, env).map(|settings| settings.urls).map_err(|e| e.to_string())
        };
        let section = "urls = [\"http://test\"]\nuser = \"test\"";
        assert_eq!(test(section, &[]).unwrap(), ["http://test"]);
        assert_eq!(test(section, &[(URL, "http://test"), (USER, "test")]).unwrap(), ["http://test"]);
        for (name, value) in [(URL, "http://production"), (USER, "admin")] {
            let error = test(section, &[(name, value)]).unwrap_err();
            assert!(error.contains(&format!("Unset {name}")), "{error}");
        }
        assert_eq!(test("", &[(URL, "http://ci"), (USER, "ci")]).unwrap(), ["http://ci"]);
    }
}
