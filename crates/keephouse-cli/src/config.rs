//! Finding `kh.toml` and choosing the cluster to work on.

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::{env, fs};

use keephouse_core::config::{Access, ClusterConfig, Config, Provider};
use keephouse_core::{ClusterName, Error, Result};
use keephouse_docker::CLICKHOUSE_CLUSTER;

use crate::backend::nodes::NewRoles;
use crate::backend::{Change, Target};
use crate::ops::one_role;

const FILE: &str = "kh.toml";
const LOCAL: &str = "local";

const EXAMPLE: &str = "\
[clusters.prod]
provider = \"aws\"
region = \"eu-west-1\"
clickhouse_cluster = \"main\"
password = { env = \"CLICKHOUSE_PASSWORD\" }";

/// Where this process looks for its config.
#[derive(Debug, Clone)]
pub struct Environment {
    /// Or why it cannot be read. Many commands do not need it, so that is no failure yet.
    pub working_dir: Result<PathBuf, String>,
    /// `KH_CONFIG`.
    pub kh_config: Option<PathBuf>,
    /// The user's config folder, usually `~/.config`.
    pub config_home: Option<PathBuf>,
}

impl Environment {
    #[must_use]
    pub fn of_process() -> Self {
        let set = |name| env::var_os(name).filter(|v: &OsString| !v.is_empty()).map(PathBuf::from);
        Self {
            working_dir: env::current_dir().map_err(|e| e.to_string()),
            kh_config: set("KH_CONFIG"),
            config_home: set("XDG_CONFIG_HOME")
                .filter(|p| p.is_absolute())
                .or_else(|| set("HOME").map(|home| home.join(".config"))),
        }
    }

    /// Read the config file and choose a cluster from it.
    ///
    /// # Errors
    /// When there is no config file, it is broken, or it does not settle which cluster is meant.
    pub fn target(&self, flag: Option<&Path>, cluster: Option<&str>) -> Result<Target> {
        let path = self.find(flag)?;
        let (cluster, config) = select(load(&path)?, &path, cluster)?;
        let target = Target { cluster, config, config_file: Some(path) };
        tracing::debug!(cluster = %target.cluster, config_file = ?target.config_file, "chose the cluster");
        Ok(target)
    }

    fn find(&self, flag: Option<&Path>) -> Result<PathBuf> {
        for (source, path) in [("--config", flag), ("KH_CONFIG", self.kh_config.as_deref())] {
            if let Some(path) = path {
                let path = if path.is_absolute() { path.to_owned() } else { self.working_dir()?.join(path) };
                // Falling back to another file here could mean working on another cluster.
                return if path.is_file() {
                    Ok(path)
                } else {
                    Err(Error::Config(format!("{source} names {}, which is not a file", path.display())))
                };
            }
        }
        let user = self.config_home.as_ref().map(|home| home.join("keephouse").join(FILE));
        let working_dir = self.working_dir()?;
        for path in working_dir.ancestors().map(|dir| dir.join(FILE)).chain(user.clone()) {
            match path.symlink_metadata() {
                Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
                // Whatever is there was meant to be used, so if it cannot be read, that is the error. Going on to the
                // next file could mean working on another cluster here too.
                _ => return Ok(path),
            }
        }
        let user = user.map(|p| format!(" or {}", p.display())).unwrap_or_default();
        Err(Error::Config(format!(
            "there is no {FILE} in {} or a folder above it. Create one there{user}, for example:\n\n{EXAMPLE}\n\n\
             To try kh out without a cluster, run `kh local up`",
            working_dir.display()
        )))
    }

    fn working_dir(&self) -> Result<&Path> {
        self.working_dir.as_deref().map_err(|e| {
            Error::Config(format!(
                "cannot read the working directory: {e}. Change to a folder that exists, or give --config a full path"
            ))
        })
    }
}

/// The cluster `kh local` works on. It is always in Docker, whatever a config file says about the name, so these
/// commands cannot reach a real cluster.
#[must_use]
pub fn local(cluster: Option<&str>) -> Target {
    Target {
        cluster: ClusterName::new(cluster.unwrap_or(LOCAL)),
        config: ClusterConfig {
            provider: Provider::Docker,
            region: None,
            clickhouse_cluster: CLICKHOUSE_CLUSTER.into(),
            access: Access::Exec,
            user: "default".into(),
            password: None,
            database: None,
            backups: None,
            max_backup_age_hours: None,
            dns_zone: None,
            new_nodes: None,
            silence: Vec::new(),
        },
        config_file: None,
    }
}

/// What to call a setting that is missing.
pub(crate) fn setting(target: &Target, name: &str) -> String {
    let file = target.config_file.as_ref().map_or_else(|| FILE.into(), |path| path.display().to_string());
    format!("`{name}` for the cluster `{}` in {file}", target.cluster)
}

/// Ask for what a change cannot do without, before anything looks at the cluster.
///
/// # Errors
/// When a setting is missing. It says which one, and what it looks like. Or when the provider has no such thing.
pub(crate) fn check(target: &Target, change: &Change) -> Result<()> {
    let makes_a_machine = matches!(change, Change::AddNode(_) | Change::ReplaceNode { .. });
    if makes_a_machine && target.config.provider == Provider::Aws && target.config.new_nodes.is_none() {
        let secret = |name| format!("\"/clickhouse/{}/{name}\"", target.cluster);
        return Err(Error::Config(format!(
            "a new node has to know the secrets of the cluster. Set {}, for example:\n\n\
             new_nodes = {{ interserver_password = {}, cluster_secret = {} }}\n\n\
             Both are names of SSM parameters, which hold what the other nodes use",
            setting(target, "new_nodes"),
            secret("interserver-password"),
            secret("cluster-secret"),
        )));
    }
    if matches!(change, Change::AddNode(NewRoles::Both { .. })) && target.config.provider == Provider::Docker {
        return Err(one_role());
    }
    Ok(())
}

/// How to reach the local cluster with the other commands.
///
/// # Errors
/// Never in practice: the values are plain text.
pub(crate) fn how_to_use(local: &ClusterName) -> Result<String> {
    let table = |key: &str, value: toml::Value| toml::Table::from_iter([(key.to_owned(), value)]);
    let mut settings = table("provider", "docker".into());
    settings.insert("clickhouse_cluster".into(), CLICKHOUSE_CLUSTER.into());
    let clusters = table("clusters", table(local.as_str(), settings.into()).into());
    let text = toml::to_string(&clusters).map_err(|e| Error::Other(Box::new(e)))?;
    Ok(format!("To use it with other commands, put this in {FILE}:\n\n{}", text.trim_end()))
}

fn load(path: &Path) -> Result<Config> {
    let shown = path.display().to_string();
    let text = fs::read_to_string(path).map_err(|e| {
        Error::Config(format!("cannot read {shown}: {e}. Repair or remove it, or name another file with --config"))
    })?;
    Config::parse(&text, &shown)
}

fn select(mut config: Config, path: &Path, wanted: Option<&str>) -> Result<(ClusterName, ClusterConfig)> {
    let shown = path.display();
    let names = config.clusters.keys().map(|n| format!("`{n}`")).collect::<Vec<_>>().join(", ");
    let name = match wanted {
        Some(name) => name.to_owned(),
        None => {
            let mut all = config.clusters.keys();
            match (all.next(), all.next()) {
                (Some(only), None) => only.clone(),
                (None, _) => {
                    return Err(Error::Config(format!(
                        "{shown} defines no cluster. Add one, for example:\n\n{EXAMPLE}"
                    )));
                }
                _ => {
                    return Err(Error::Config(format!(
                        "{shown} defines several clusters: {names}. Choose one with --cluster"
                    )));
                }
            }
        }
    };
    match config.clusters.remove(&name) {
        Some(config) => Ok((ClusterName::new(name), config)),
        None if names.is_empty() => Err(Error::Config(format!("{shown} defines no cluster `{name}`, nor any other"))),
        None => Err(Error::Config(format!("{shown} defines no cluster `{name}`. It defines {names}"))),
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    const ONE: &str = "[clusters.prod]\nprovider = \"aws\"\nclickhouse_cluster = \"main\"\n";

    /// A folder tree with an empty user config folder and an empty working directory three levels down.
    fn place() -> (TempDir, Environment) {
        let root = tempfile::tempdir().unwrap();
        let working_dir = root.path().join("work/a/b");
        let config_home = root.path().join("config");
        fs::create_dir_all(&working_dir).unwrap();
        fs::create_dir_all(config_home.join("keephouse")).unwrap();
        let environment = Environment { working_dir: Ok(working_dir), kh_config: None, config_home: Some(config_home) };
        (root, environment)
    }

    fn here(environment: &Environment) -> PathBuf {
        environment.working_dir.as_ref().unwrap().join(FILE)
    }

    fn named(name: &str) -> String {
        ONE.replace("prod", name)
    }

    fn error(environment: &Environment, flag: Option<&Path>, cluster: Option<&str>) -> String {
        environment.target(flag, cluster).unwrap_err().to_string()
    }

    fn place_with(text: &str) -> (TempDir, Environment) {
        let (root, environment) = place();
        fs::write(here(&environment), text).unwrap();
        (root, environment)
    }

    fn broken(text: &str) -> String {
        error(&place_with(text).1, None, None)
    }

    #[test]
    fn the_nearest_source_wins() {
        let (root, mut environment) = place();
        let chosen = |e: &Environment, flag: Option<&Path>| e.target(flag, None).unwrap().cluster.to_string();

        fs::write(root.path().join("config/keephouse/kh.toml"), named("user")).unwrap();
        assert_eq!(chosen(&environment, None), "user");
        fs::write(root.path().join("work/kh.toml"), named("above")).unwrap();
        assert_eq!(chosen(&environment, None), "above");
        fs::write(root.path().join("work/a/b/kh.toml"), named("here")).unwrap();
        assert_eq!(chosen(&environment, None), "here");
        fs::write(root.path().join("env.toml"), named("env")).unwrap();
        environment.kh_config = Some(root.path().join("env.toml"));
        assert_eq!(chosen(&environment, None), "env");
        fs::write(root.path().join("work/a/b/flag.toml"), named("flag")).unwrap();
        assert_eq!(chosen(&environment, Some(Path::new("flag.toml"))), "flag");
    }

    #[test]
    fn a_named_file_that_is_missing_is_never_replaced_by_another() {
        let (root, mut environment) = place();
        fs::write(root.path().join("work/kh.toml"), ONE).unwrap();
        assert!(error(&environment, Some(Path::new("no.toml")), None).contains("--config names"));
        environment.kh_config = Some("gone.toml".into());
        assert!(error(&environment, None, None).contains("KH_CONFIG names"));
    }

    #[test]
    fn a_file_that_cannot_be_used_is_never_replaced_by_another() {
        let (root, environment) = place();
        fs::write(root.path().join("config/keephouse/kh.toml"), ONE).unwrap();
        let path = here(&environment);
        std::os::unix::fs::symlink("/nowhere/kh.toml", &path).unwrap();
        let told = |text: &str| assert!(text.contains(&format!("cannot read {}", path.display())), "{text}");
        told(&error(&environment, None, None));
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        told(&error(&environment, None, None));
        fs::remove_dir(&path).unwrap();
        assert!(environment.target(None, None).is_ok(), "now there is only one file");
    }

    #[test]
    fn a_folder_that_cannot_be_searched_is_not_an_empty_one() {
        use std::os::unix::fs::PermissionsExt;
        let (root, environment) = place();
        fs::write(root.path().join("config/keephouse/kh.toml"), ONE).unwrap();
        let above = root.path().join("work/a");
        fs::set_permissions(&above, fs::Permissions::from_mode(0o000)).unwrap();
        // root may look everywhere, and then there is nothing to test.
        let locked = above.join(FILE).symlink_metadata().is_err_and(|e| e.kind() == ErrorKind::PermissionDenied);
        let result = environment.target(None, None);
        fs::set_permissions(&above, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(result.is_err(), locked, "{result:?}");
    }

    #[test]
    fn a_home_that_is_not_a_folder_is_only_a_missing_file() {
        let (_root, mut environment) = place();
        environment.config_home = Some("/dev/null/.config".into());
        assert!(error(&environment, None, None).contains("there is no kh.toml"));
    }

    #[test]
    fn a_working_directory_that_is_gone_matters_only_when_it_is_needed() {
        let (root, mut environment) = place();
        fs::write(root.path().join("config/keephouse/kh.toml"), ONE).unwrap();
        fs::write(root.path().join("full.toml"), ONE).unwrap();
        environment.working_dir = Err("it was removed".into());
        for flag in [None, Some(Path::new("relative.toml"))] {
            assert!(error(&environment, flag, None).contains("cannot read the working directory: it was removed"));
        }
        assert!(environment.target(Some(&root.path().join("full.toml")), None).is_ok());
    }

    #[test]
    fn no_config_shows_how_to_write_one() {
        let (root, environment) = place();
        let text = error(&environment, None, None);
        assert!(text.contains(&root.path().join("config/keephouse/kh.toml").display().to_string()), "{text}");
        assert!(Config::parse(EXAMPLE, FILE).is_ok(), "the example must work");
        assert!(text.contains(EXAMPLE), "{text}");
    }

    /// Every setting is there, so a new one in the core makes this fail until the example has it.
    #[test]
    fn the_example_file_has_every_setting() {
        let text = include_str!("../docs/kh.toml");
        let config = Config::parse(text, "docs/kh.toml").unwrap();
        let prod = config.clusters["prod"].clone();
        assert!(!prod.silence.is_empty() && config.clusters.contains_key("try"));
        let all = toml::Table::try_from(&prod).unwrap();
        // Written again, a setting that is missing in the file has its default and shows, or is unset and does not.
        let ClusterConfig {
            provider: _,
            region,
            clickhouse_cluster: _,
            access: _,
            user: _,
            password,
            database,
            backups,
            max_backup_age_hours,
            dns_zone,
            new_nodes,
            silence: _,
        } = prod;
        let set = [region.is_some(), password.is_some(), backups.is_some(), max_backup_age_hours.is_some()];
        assert!(set.into_iter().chain([database.is_some(), dns_zone.is_some(), new_nodes.is_some()]).all(|set| set));
        let nested = all["new_nodes"].as_table().into_iter().chain(all["silence"][0].as_table()).flat_map(|t| t.keys());
        for key in all.keys().chain(nested) {
            let line = |line: &str| line.starts_with(&format!("{key} = ")) || line.contains(&format!(".{key}]"));
            assert!(text.lines().any(line), "no {key}");
        }
        for other in ["access = {", "{ env = ", "{ secrets-manager = "] {
            let found = text.lines().find_map(|line| line.trim_start_matches(['#', ' ']).strip_prefix(other));
            let value = format!("{other}{}", found.unwrap_or_else(|| panic!("no {other}")));
            let value = value.split("    ").next().unwrap();
            let value = if other.starts_with('{') { format!("password = {value}") } else { value.to_owned() };
            assert!(Config::parse(&format!("{ONE}{value}"), "x").is_ok(), "{value}");
        }
    }

    #[test]
    fn several_clusters_need_a_choice() {
        let (_root, environment) = place();
        fs::write(here(&environment), named("prod") + &named("test")).unwrap();
        assert!(error(&environment, None, None).contains("several clusters: `prod`, `test`"));
        assert_eq!(environment.target(None, Some("test")).unwrap().cluster.as_str(), "test");
        assert!(error(&environment, None, Some("tset")).contains("no cluster `tset`. It defines `prod`, `test`"));
    }

    #[test]
    fn a_broken_file_is_named_with_the_line() {
        let text = broken(&ONE.replace("clickhouse_cluster", "clickhouse_clutser"));
        assert!(text.contains("kh.toml, line 3: ") && text.contains("clickhouse_clutser"), "{text}");
        assert!(broken("[clusters").contains("kh.toml, line 1: "));
        assert!(broken("").contains("clusters"));
        assert!(broken("[clusters]").contains("defines no cluster"));
        assert!(broken("[clusters.a]\nprovider = \"gcp\"\nclickhouse_cluster = \"m\"").contains("kh.toml, line 2: "));
    }

    #[test]
    fn a_password_in_the_file_is_not_repeated() {
        let places = [
            "clusters = VALUE".into(),
            "clusters.prod = VALUE".into(),
            "[clusters]\npassword = VALUE\n[clusters.prod]\nprovider = \"aws\"\nclickhouse_cluster = \"main\"".into(),
            "[[clusters.prod]]\npassword = VALUE".into(),
            format!("password = VALUE\n{ONE}"),
            format!("{ONE}pasword = VALUE"),
            format!("{ONE}password = VALUE"),
            format!("{ONE}password.env = VALUE"),
            format!("{ONE}password = {{ env = VALUE }}"),
            format!("{ONE}password = {{ pass = VALUE }}"),
            format!("{ONE}password = {{ env = \"A\", ssm-parameter = VALUE }}"),
            format!("{ONE}user = VALUE"),
            format!("{ONE}region = VALUE"),
            format!("{ONE}access = VALUE"),
            ONE.replace("\"aws\"", "VALUE"),
            ONE.replace("\"main\"", "VALUE"),
        ];
        let values = [
            "\"hunter2\"",
            "'hunter2'",
            "\"hunter2, expected hunter2\"",
            "[\"hunter2\"]",
            "{ env = [\"hunter2\"] }",
            "{ key = \"hunter2\" }",
            "\"hunter2",
            "\"\"\"hunter2",
            "'hunter2' x",
            "hunter2",
            "82364823",
            "82364823.5",
            "0x4e8c9d7",
            "82364823648236482364823648236482364823648236482364",
            "1979-05-27",
        ];
        for place in &places {
            for value in values {
                let (_root, environment) = place_with(&place.replace("VALUE", value));
                // Some of these are valid, such as a user called hunter2.
                let Err(error) = environment.target(None, None) else { continue };
                let text = error.to_string();
                let leaks = ["hunter2", "82364823", "4e8c9d7", "1979"].into_iter().any(|secret| text.contains(secret));
                assert!(!leaks, "{place} with {value}: {text}");
            }
        }
        assert!(broken(&format!("{ONE}password = \"x\"")).contains("write where to read the password"));
        assert!(broken("[clusters]\npassword = \"x\"").contains("`password` stands directly under [clusters]"));
        assert!(broken(&format!("{ONE}password = {{ env = 1 }}")).contains("kh.toml, line 4: expected a string"));
        assert!(broken(&format!("{ONE}password = {{ ssm = \"/x\" }}")).contains("expected one of `env`"));
    }

    #[test]
    fn the_local_cluster_is_never_a_real_one() {
        assert_eq!(local(None).cluster.as_str(), "local");
        assert_eq!(local(Some("prod")).config.provider, Provider::Docker);
    }

    #[test]
    fn the_advice_after_local_up_works() {
        let (_root, environment) = place();
        let advice = how_to_use(&ClusterName::new("my lab")).unwrap();
        fs::write(here(&environment), advice.split_once(":\n").unwrap().1).unwrap();
        let (found, meant) = (environment.target(None, None).unwrap(), local(Some("my lab")));
        assert_eq!((found.cluster, found.config), (meant.cluster, meant.config));
    }
}
