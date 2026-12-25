use std::fmt;
use std::str::FromStr;

use keephouse_core::{Error, OLDEST_SUPPORTED};

/// An exact ClickHouse version of four numbers, such as `26.8.74.6`. Packages are pinned to it, so
/// "latest" or `26.8` will not do. Versions before [`OLDEST_SUPPORTED`] are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version([u32; 4]);

impl FromStr for Version {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        let parts: Option<Vec<u32>> =
            text.split('.').map(|part| part.parse().ok().filter(|number: &u32| number.to_string() == part)).collect();
        let Some(Ok(numbers)) = parts.map(<[u32; 4]>::try_from) else {
            return Err(Error::Config(format!(
                "`{text}` is not an exact ClickHouse version; write all four numbers, for example 26.8.74.6"
            )));
        };
        let (major, minor) = OLDEST_SUPPORTED;
        if numbers < [major, minor, 0, 0] {
            let why = format!("ClickHouse {text} is too old; keephouse needs {major}.{minor} or newer");
            return Err(Error::Config(why));
        }
        Ok(Self(numbers))
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [major, minor, patch, build] = self.0;
        write!(f, "{major}.{minor}.{patch}.{build}")
    }
}

impl Version {
    pub(crate) fn numbers(self) -> [u32; 4] {
        self.0
    }

    /// The release line that ClickHouse's `compatibility` setting takes, such as `26.8`.
    #[must_use]
    pub fn line(&self) -> String {
        format!("{}.{}", self.0[0], self.0[1])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_exact_supported_versions() {
        let version: Version = "26.8.74.6".parse().unwrap();
        assert_eq!((version.to_string().as_str(), version.line().as_str()), ("26.8.74.6", "26.8"));
        for bad in ["", "26.8", "26.8.74.6.1", "26.8.74.6-1", "26.8.74.+6", "26.08.74.6", "latest", "26.8.74.6\n"] {
            assert!(bad.parse::<Version>().is_err(), "{bad:?}");
        }
        for old in ["25.8.33.6", "26.2.99.99"] {
            assert!(old.parse::<Version>().unwrap_err().to_string().contains("too old"), "{old}");
        }
        assert!("26.3.0.1".parse::<Version>().is_ok());
    }

    #[test]
    fn versions_compare_by_number() {
        assert!("26.12.1.1".parse::<Version>().unwrap() > "26.8.74.6".parse().unwrap());
    }
}
