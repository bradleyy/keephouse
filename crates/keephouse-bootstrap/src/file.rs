use std::fmt;

/// A file on a node. The fields are what [`keephouse_core::exec::NodeExec::put_file`] takes.
#[derive(Clone, PartialEq, Eq)]
pub struct NodeFile {
    pub path: &'static str,
    pub contents: String,
    pub mode: u32,
    /// `user:group`.
    pub owner: &'static str,
    /// The contents must not be logged, printed, or put into user data or a command.
    pub secret: bool,
}

impl NodeFile {
    /// A file that belongs to root and that everybody may read.
    pub(crate) fn system(path: &'static str, contents: impl Into<String>) -> Self {
        Self { path, contents: contents.into(), mode: 0o644, owner: "root:root", secret: false }
    }

    pub(crate) fn program(path: &'static str, contents: impl Into<String>) -> Self {
        Self { mode: 0o755, ..Self::system(path, contents) }
    }

    /// Something only keephouse needs to read.
    pub(crate) fn private(path: &'static str, contents: impl Into<String>) -> Self {
        Self { mode: 0o600, ..Self::system(path, contents) }
    }

    /// Configuration of ClickHouse or Keeper.
    pub(crate) fn config(path: &'static str, contents: impl Into<String>) -> Self {
        Self { mode: 0o400, owner: "clickhouse:clickhouse", ..Self::system(path, contents) }
    }
}

impl fmt::Debug for NodeFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeFile")
            .field("path", &self.path)
            .field("contents", if self.secret { &"[secret]" } else { &self.contents })
            .field("mode", &format_args!("{:o}", self.mode))
            .field("owner", &self.owner)
            .field("secret", &self.secret)
            .finish()
    }
}
