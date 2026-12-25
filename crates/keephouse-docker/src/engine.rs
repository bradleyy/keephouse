//! What Docker has to offer before a node can run on it.

use keephouse_core::{Refusal, Result};

use crate::command::docker;

/// The first version that gives a container cgroups of its own to write to, which systemd needs.
const OLDEST: u32 = 28;

/// Refuse a Docker that no node can run on, before anything is downloaded, built or made.
pub(crate) async fn check() -> Result<()> {
    check_versions(&docker(&["version", "--format", "{{.Client.Version}} {{.Server.Version}}"]).await?)?;
    check_cgroups(&docker(&["info", "--format", "{{.CgroupVersion}}"]).await?)
}

/// What a container needs so that systemd in it can write to its own cgroups. Without `--privileged`.
pub(crate) async fn own_cgroups() -> Result<&'static [&'static str]> {
    Ok(options_for(&docker(&["info", "--format", "{{.OperatingSystem}}"]).await?))
}

fn options_for(engine: &str) -> &'static [&'static str] {
    // Kiri takes the option and does nothing about it (seen on 0.3.4). There `image/boot` makes them writable. It needs
    // this right for that, and gives it up before systemd starts.
    if engine.trim() == "Kiri" {
        return &["--cgroupns", "private", "--cap-add", "SYS_ADMIN"];
    }
    &["--cgroupns", "private", "--security-opt", "writable-cgroups=true"]
}

fn check_versions(versions: &str) -> Result<()> {
    let mut versions = versions.split(' ');
    for part in ["`docker` command", "Docker engine"] {
        let version = versions.next().unwrap_or_default();
        if version.split('.').next().and_then(|n| n.parse::<u32>().ok()).is_none_or(|major| major < OLDEST) {
            let reason =
                format!("local nodes need Docker {OLDEST} or later, and the version of this {part} is `{version}`");
            return Err(Refusal::new("docker-too-old", reason).with_fix("Update Docker").into());
        }
    }
    Ok(())
}

fn check_cgroups(version: &str) -> Result<()> {
    if version == "2" {
        return Ok(());
    }
    let reason =
        format!("local nodes run systemd, which needs cgroups v2, and this Docker engine has version `{version}`");
    Err(Refusal::new("no-cgroups-v2", reason)
        .with_fix("Start the Linux that Docker runs on with `systemd.unified_cgroup_hierarchy=1`, or use a newer one")
        .into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_old_docker_is_refused_by_its_version() {
        for fine in ["28.0.0 28.0.0", "29.10.1 29.5.2", "28.0.4-rd 28.3.3+dfsg1"] {
            assert!(check_versions(fine).is_ok(), "{fine}");
        }
        for (old, named) in [("24.0.9 29.5.2", "command is `24.0.9`"), ("29.5.2 27.5.1", "engine is `27.5.1`")] {
            let error = check_versions(old).unwrap_err().to_string();
            assert!(error.contains(named) && error.contains("Docker 28 or later"), "{error}");
        }
        for odd in ["", "29.5.2", "29.5.2 ", "dev dev"] {
            assert!(check_versions(odd).is_err(), "{odd:?}");
        }
    }

    #[test]
    fn only_kiri_gets_the_right_to_mount() {
        assert!(options_for("Kiri\n").contains(&"SYS_ADMIN"));
        for other in ["Docker Desktop", "Ubuntu 24.04.4 LTS", ""] {
            assert_eq!(options_for(other), ["--cgroupns", "private", "--security-opt", "writable-cgroups=true"]);
        }
    }

    #[test]
    fn only_cgroups_v2_will_do() {
        assert!(check_cgroups("2").is_ok());
        for other in ["1", ""] {
            assert!(check_cgroups(other).unwrap_err().to_string().contains("cgroups v2"), "{other:?}");
        }
    }
}
