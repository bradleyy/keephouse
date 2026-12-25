//! What can go wrong between keephouse and a Keeper process.

/// Why a Keeper call failed. It arrives inside [`keephouse_core::Error::Other`]; [`KeeperError::of`]
/// gets it back out.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeeperError {
    /// Nothing could be asked, so nothing was changed.
    #[error("Keeper on {node}: could not {doing}: {why}")]
    Unreachable { node: String, doing: String, why: String },
    /// Keeper said no. Nothing was changed.
    #[error("Keeper on {node} refused to {doing}: {why}")]
    Refused { node: String, doing: String, why: String },
    /// There was no answer, or none that settles it. A change may or may not have been made.
    #[error(
        "Keeper on {node} gave no clear answer when asked to {doing}: {why}. If that was a change, it may have happened: \
         read the live state before trying again"
    )]
    Unknown { node: String, doing: String, why: String },
}

impl KeeperError {
    /// The Keeper error behind an error from this crate.
    #[must_use]
    pub fn of(error: &keephouse_core::Error) -> Option<&Self> {
        match error {
            keephouse_core::Error::Other(inner) => inner.downcast_ref(),
            _ => None,
        }
    }
}

impl From<KeeperError> for keephouse_core::Error {
    fn from(error: KeeperError) -> Self {
        Self::Other(Box::new(error))
    }
}
