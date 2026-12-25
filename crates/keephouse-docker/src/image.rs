//! The node image: the official ClickHouse image plus what makes a container behave like a machine.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::{Error, OLDEST_SUPPORTED, Refusal, Result};

use crate::command::{USUAL, failure, is_missing, run};
use crate::machine::digest;

const FILES: [(&str, &str); 12] = [
    ("Dockerfile", include_str!("../image/Dockerfile")),
    ("boot", include_str!("../image/boot")),
    ("cloud-init", include_str!("../image/cloud-init")),
    ("first-boot", include_str!("../image/first-boot")),
    ("first-boot.service", include_str!("../image/first-boot.service")),
    ("has-disk", include_str!("../image/has-disk")),
    ("keeper.xml", include_str!("../image/keeper.xml")),
    ("note-again", include_str!("../image/note-again")),
    ("note-again.service", include_str!("../image/note-again.service")),
    ("server.xml", include_str!("../image/server.xml")),
    ("service.conf", include_str!("../image/service.conf")),
    ("users.xml", include_str!("../image/users.xml")),
];

/// The Dockerfile sets this label. Other images start as well, but do not behave like a machine.
const IS_NODE: &str = "keephouse.local/node-image";

const OFFICIAL: &str = "clickhouse/clickhouse-server";

/// A download on a slow line takes a while.
const DOWNLOAD: Duration = Duration::from_secs(1800);

/// The image's name holds a digest of its files, so a new kh never runs an image an old one built.
pub(crate) fn name(prefix: &str, version: &str) -> Result<String> {
    let number = |part: &str| part.bytes().all(|b| b.is_ascii_digit()).then(|| part.parse::<u32>().ok()).flatten();
    let Some(numbers) = version.split('.').map(number).collect::<Option<Vec<u32>>>() else {
        return Err(Error::Config(format!("{version:?} is not a ClickHouse version. Write it like 26.8.74.6")));
    };
    let (year, month) = OLDEST_SUPPORTED;
    // `26` alone means the newest of that year.
    if numbers[0] < year || numbers[0] == year && numbers.get(1).is_some_and(|asked| *asked < month) {
        return Err(Error::Config(format!("ClickHouse {version} is too old: keephouse needs {year}.{month} or later")));
    }
    let contents: Vec<&str> = FILES.iter().map(|(_, text)| *text).collect();
    Ok(format!("{prefix}node:{version}-{}", &digest(&contents)[..12]))
}

/// The ClickHouse version in a name that [`name`] made.
pub(crate) fn version_of(image: &str) -> Option<&str> {
    let (_, tag) = image.rsplit_once(':')?;
    Some(tag.rsplit_once('-')?.0)
}

/// This node image when it has the version, and otherwise the one that has. That is built if it is not there.
pub(crate) async fn with_version(image: &str, version: &str) -> Result<String> {
    // `26.8` in a name was the newest of its line on that day, so it does not say which version is in it.
    if version_of(image) == Some(version) {
        return Ok(image.to_owned());
    }
    let Some((prefix, _)) = image.rsplit_once("node:") else {
        return Err(not_a_node(image, "does not have the name of a keephouse node image"));
    };
    let wanted = name(prefix, version)?;
    ensure(&wanted, version).await?;
    Ok(wanted)
}

/// Refuse an image that no node can be made from, before there is a container that nobody can use.
pub(crate) async fn check(image: &str) -> Result<()> {
    let what = match labels(image).await? {
        Some(labels) if labels.contains_key(IS_NODE) => return Ok(()),
        Some(_) => "is not a keephouse node image",
        None => "is not in this Docker engine",
    };
    Err(not_a_node(image, what))
}

fn not_a_node(image: &str, what: &str) -> Error {
    Refusal::new("not-a-node-image", format!("the image `{image}` {what}"))
        .with_fix(
            "Leave the image out to keep the version, or build one for another version with LocalCluster::node_image",
        )
        .into()
}

/// Build the image unless it is there already.
pub(crate) async fn ensure(image: &str, version: &str) -> Result<()> {
    if labels(image).await?.is_some() {
        return Ok(());
    }
    let base = format!("BASE={}", base(version).await?);
    let dir = tempfile::tempdir().map_err(|e| Error::Other(e.into()))?;
    for (file, text) in FILES {
        tokio::fs::write(dir.path().join(file), text).await.map_err(|e| Error::Other(e.into()))?;
    }
    let path = dir.path().to_string_lossy();
    // The old builder would otherwise keep the container of a command that failed.
    let args = ["build", "--force-rm", "--tag", image, "--build-arg", &base, &path];
    let built = run(&args, None, DOWNLOAD).await?;
    if built.ok {
        return Ok(());
    }
    // What the failed command said comes before Docker's own words, which are its text and its status.
    let said = format!("{}\n{}", String::from_utf8_lossy(&built.stdout).trim_end(), built.stderr);
    let lines: Vec<&str> = said.lines().collect();
    let last = lines[lines.len().saturating_sub(30)..].join("\n");
    Err(failure(&args, format!("{image} was not built. This is the end of what Docker said:\n{last}")))
}

/// Since 26.12 the plain image has no shell, and the one a node can be built from ends in `-ubuntu`.
/// Older versions have only the plain one.
async fn base(version: &str) -> Result<String> {
    let mut problems = Vec::new();
    for image in [format!("{OFFICIAL}:{version}-ubuntu"), format!("{OFFICIAL}:{version}")] {
        if labels(&image).await?.is_some() {
            return Ok(image);
        }
        let args = ["pull", "--quiet", &image];
        let pulled = run(&args, None, DOWNLOAD).await?;
        if pulled.ok {
            return Ok(image);
        }
        // Only the registry's own word makes the plain image the right one. Building from it after any
        // other failure would hide what really went wrong.
        if !pulled.stderr.ends_with(&format!("{image}: not found")) && !pulled.stderr.contains("manifest unknown") {
            return Err(failure(&args, pulled.stderr));
        }
        problems.push(pulled.stderr);
    }
    Err(failure(&["pull"], format!("there is no ClickHouse image for version {version}. {}", problems.join(". "))))
}

/// The labels of an image, or `None` when it is not in this Docker engine.
async fn labels(image: &str) -> Result<Option<BTreeMap<String, String>>> {
    let args = ["image", "inspect", "--format", "{{json .Config.Labels}}", image];
    let seen = run(&args, None, USUAL).await?;
    if !seen.ok {
        return if is_missing(&seen.stderr) { Ok(None) } else { Err(failure(&args, seen.stderr)) };
    }
    // An image without labels says `null`.
    let labels: Option<_> =
        serde_json::from_slice(&seen.stdout).map_err(|e| failure(&args, format!("cannot read its answer: {e}")))?;
    Ok(Some(labels.unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_is_only_digits_and_dots() {
        let image = name("kh-", "26.8.74.6").unwrap();
        assert!(image.starts_with("kh-node:26.8.74.6-"));
        assert_eq!(version_of(&image), Some("26.8.74.6"));
        for good in ["26", "26.3", "26.12.5.12", "27.1"] {
            assert!(name("kh-", good).is_ok(), "{good}");
        }
        for bad in ["", "latest", "26.8 --privileged", "26.8/x", "$(id)", "26..8", "+26.8", "26.2", "25.12", "25"] {
            assert!(name("kh-", bad).is_err(), "{bad}");
        }
    }
}
