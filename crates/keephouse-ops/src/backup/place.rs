//! Where backups are, and what they are called.

use std::fmt;

use jiff::Timestamp;
use keephouse_core::{ClusterName, Error, Result};
use serde::{Deserialize, Serialize};

/// The folder with the backups of one cluster.
///
/// ```text
/// <root>/<cluster>/catalogue/<backup>.json          written last: this backup is complete
/// <root>/<cluster>/<backup>/<shard>/<attempt>.json  what was known when the attempt began
/// <root>/<cluster>/<backup>/<shard>/<attempt>/...   what ClickHouse wrote for one shard
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    url: String,
    /// The same folder as ClickHouse writes it in `_path`: the bucket and then the key.
    path: String,
}

pub(super) const CATALOGUE: &str = "catalogue";
pub(super) const MANIFEST: &str = ".backup";
/// What belongs to a backup below its own folder, as a regular expression of ClickHouse. Only this is
/// ever deleted.
pub(super) const OWN_OBJECTS: &str =
    r"^[0-9]{8}T[0-9]{6}Z-(full|incremental)/[A-Za-z0-9._-]+/[0-9]+(\.json|/(\.backup|\.lock|(data|metadata)/.+))$";

/// Letters that mean nothing special in a URL, a glob, a shell or XML.
fn is_plain(text: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
}

/// A shard or a cluster gives its name to a folder.
pub(super) fn folder<'a>(what: &str, name: &'a str) -> Result<&'a str> {
    if is_plain(name) && !name.starts_with('.') && name != CATALOGUE {
        return Ok(name);
    }
    Err(Error::Config(format!(
        "{what} `{name}` cannot be the name of a folder for backups; use letters, digits, `.`, `_` and `-`"
    )))
}

impl Place {
    /// `root` is `s3://bucket/prefix`, or the address of another S3 server with the bucket in its path,
    /// as in `https://storage.example.com/bucket/prefix`. `region` is that of the bucket, and is needed
    /// for `s3://` only. `cluster` is the one whose backups these are; to restore into another cluster,
    /// name the old one here.
    ///
    /// # Errors
    /// When one of them does not fit into an address, or the address holds a password.
    pub fn new(root: &str, region: Option<&str>, cluster: &ClusterName) -> Result<Self> {
        let wrong = |why: &str| Error::Config(format!("the place for backups {why}"));
        let (scheme, rest) = root
            .split_once("://")
            .filter(|(scheme, _)| ["s3", "http", "https"].contains(scheme))
            .ok_or_else(|| wrong("has to begin with s3://, https:// or http://"))?;
        // The address goes into the query log, so it is not repeated here either.
        if rest.contains(['@', '?', '#']) {
            return Err(wrong("holds a `@`, `?` or `#`; keephouse uses the role of the machines and no keys"));
        }
        let mut folders: Vec<_> = rest.trim_end_matches('/').split('/').collect();
        let host = folders.remove(0);
        let (name, port) = host.split_once(':').map_or((host, "0"), |(name, port)| (name, port));
        if !is_plain(name) || port.parse::<u16>().is_err() || !folders.iter().all(|part| is_plain(part)) {
            return Err(wrong("may only have letters, digits, `.`, `_`, `-` and `/` in it"));
        }
        folders.push(folder("cluster", cluster.as_str())?);
        let key = folders.join("/");
        if scheme != "s3" {
            if folders.len() < 2 {
                return Err(wrong("has no bucket in it"));
            }
            return Ok(match amazon_bucket(name) {
                Some(bucket) => Self { url: format!("{scheme}://{host}/{key}"), path: format!("{bucket}/{key}") },
                None => Self { url: format!("{scheme}://{host}/{key}"), path: key },
            });
        }
        let region = region.filter(|r| is_plain(r)).ok_or_else(|| wrong("is in a region that is not known; set it"))?;
        let domain = if region.starts_with("cn-") { "amazonaws.com.cn" } else { "amazonaws.com" };
        let url = if name.contains('.') {
            // The certificate of Amazon does not cover a host name with one more dot.
            format!("https://s3.{region}.{domain}/{name}/{key}")
        } else {
            format!("https://{name}.s3.{region}.{domain}/{key}")
        };
        Ok(Self { url, path: format!("{name}/{key}") })
    }

    /// Only its own cluster may add to a place or delete from it: nobody else can tell whether it is in
    /// use.
    pub(super) fn must_be_of(&self, cluster: &ClusterName) -> Result<()> {
        if self.path.ends_with(&format!("/{cluster}")) {
            return Ok(());
        }
        Err(Error::Config(format!("{self} is not where cluster `{cluster}` keeps its backups")))
    }

    /// The address of something in this folder.
    pub(super) fn url(&self, inside: &str) -> String {
        format!("{}/{inside}", self.url)
    }

    /// Where the part of `_path` starts that comes after `inside`, counted from 1 as SQL does.
    pub(super) fn after(&self, inside: &str) -> usize {
        let folder = if inside.is_empty() { 0 } else { inside.len() + 1 };
        self.path.len() + 1 + folder + 1
    }
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

/// `bucket.s3.eu-west-1.amazonaws.com` has the bucket in the host name.
fn amazon_bucket(host: &str) -> Option<&str> {
    let (front, _) = host.split_once(".amazonaws.com")?;
    let at = front.rfind(".s3.").or_else(|| front.rfind(".s3-")).or_else(|| {
        // Without a region.
        front.strip_suffix(".s3").map(str::len)
    })?;
    Some(&front[..at])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    /// Everything.
    Full,
    /// What the newest full backup does not have. It cannot be restored without that one.
    Incremental,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full => "full",
            Self::Incremental => "incremental",
        })
    }
}

const MOMENT: &str = "%Y%m%dT%H%M%SZ";

/// A backup is called after the moment at which it was begun, by the clock of a server. Everything that
/// was acknowledged before that is in it.
pub(super) fn name(begun: Timestamp, kind: Kind) -> String {
    format!("{}-{kind}", begun.strftime(MOMENT))
}

/// `None` when keephouse does not make such names.
pub(super) fn parse_name(text: &str) -> Option<(Timestamp, Kind)> {
    let (moment, kind) = text.split_once('-')?;
    let kind = [Kind::Full, Kind::Incremental].into_iter().find(|k| k.to_string() == kind)?;
    let begun: Timestamp = moment.parse().ok()?;
    // Moments can be written in other ways too.
    (name(begun, kind) == text).then_some((begun, kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(root: &str) -> Result<Place> {
        Place::new(root, Some("eu-west-1"), &ClusterName::new("prod"))
    }

    #[test]
    fn a_bucket_becomes_an_address() {
        for (root, url, path) in [
            ("s3://b/x/y/", "https://b.s3.eu-west-1.amazonaws.com/x/y/prod", "b/x/y/prod"),
            ("s3://b", "https://b.s3.eu-west-1.amazonaws.com/prod", "b/prod"),
            ("s3://my.b/x", "https://s3.eu-west-1.amazonaws.com/my.b/x/prod", "my.b/x/prod"),
            ("http://s3:9000/b/x", "http://s3:9000/b/x/prod", "b/x/prod"),
            ("https://b.s3.eu-west-1.amazonaws.com/x", "https://b.s3.eu-west-1.amazonaws.com/x/prod", "b/x/prod"),
            ("https://b.s3.amazonaws.com/x", "https://b.s3.amazonaws.com/x/prod", "b/x/prod"),
        ] {
            assert_eq!(place(root).unwrap(), Place { url: url.into(), path: path.into() }, "{root}");
        }
        let place = place("s3://b/x").unwrap();
        assert!(place.must_be_of(&ClusterName::new("prod")).is_ok());
        assert!(place.must_be_of(&ClusterName::new("rod")).is_err());
        assert_eq!(&"b/x/prod/20260102T030405Z-full/1"[place.after("") - 1..], "20260102T030405Z-full/1");
        assert_eq!(&"b/x/prod/a/1/2"[place.after("a") - 1..], "1/2");
    }

    #[test]
    fn odd_places_are_refused_and_not_repeated() {
        for root in [
            "b/x",
            "ftp://b/x",
            "s3://",
            "s3://key:hunter2@b/x",
            "s3://b/x?hunter2",
            "s3://b/a//b",
            "s3://b/hunter2*",
            "s3://b/{hunter2}",
            "s3://b/a b",
            "s3://b/<hunter2>",
            "s3://b/'",
            "http://s3:9000",
            "http://s3:hunter2/b",
        ] {
            let error = place(root).unwrap_err().to_string();
            assert!(!error.contains("hunter2"), "{error}");
        }
        assert!(Place::new("s3://b", None, &ClusterName::new("prod")).is_err(), "no region");
        for cluster in ["", "a/b", "..", "a b", "catalogue"] {
            assert!(Place::new("s3://b", Some("r"), &ClusterName::new(cluster)).is_err(), "{cluster}");
        }
    }

    #[test]
    fn a_name_says_when_and_what() {
        let begun: Timestamp = "2026-12-24T01:43:27Z".parse().unwrap();
        for kind in [Kind::Full, Kind::Incremental] {
            assert_eq!(parse_name(&name(begun, kind)), Some((begun, kind)));
        }
        assert_eq!(name(begun, Kind::Full), "20261224T014327Z-full");
        for other in ["", "manual", "20261224T014327Z", "20261224T014327Z-weekly", "20261324T014327Z-full", "2026-full"]
        {
            assert_eq!(parse_name(other), None, "{other}");
        }
    }
}
