//! Running a command on a node.

use std::time::Duration;

use async_trait::async_trait;

use crate::error::Result;
use crate::node::Node;

/// A shell script to run as root on one node.
#[derive(Debug, Clone)]
pub struct Script {
    pub body: String,
    pub timeout: Duration,
    /// Shown in logs and errors in place of `body`, which may be long or sensitive.
    pub label: String,
    /// It makes a network namespace. Root on a machine may do that, and root in a container only when it is given more
    /// rights for this one script.
    pub own_network: bool,
}

impl Script {
    pub fn new(label: impl Into<String>, body: impl Into<String>) -> Self {
        Self { body: body.into(), timeout: Duration::from_secs(60), label: label.into(), own_network: false }
    }

    #[must_use]
    pub fn with_own_network(self) -> Self {
        Self { own_network: true, ..self }
    }

    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub status: i32,
    pub stdout: String,
    pub stderr: String,
    /// The provider cut the output short. Callers that parse `stdout` must treat this as an error.
    pub truncated: bool,
}

impl Output {
    #[must_use]
    pub fn success(&self) -> bool {
        self.status == 0
    }
}

#[async_trait]
pub trait NodeExec: Send + Sync {
    /// Run `script`, unchanged, at most once, with bash and without a terminal (with one,
    /// `clickhouse-client` would ask there for a password). A non-zero exit status is an `Ok` output, not an error,
    /// and is reported as it is from 0 to 255. [`crate::Error::NotSent`] means that it did not run; any other error
    /// means that it may have.
    async fn run(&self, node: &Node, script: &Script) -> Result<Output>;

    /// Write a file atomically, with the given mode and `user:group` owner, creating missing parent
    /// folders. `contents` may be a secret: never put it in a command line, a log, or a command
    /// history the provider keeps.
    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()>;
}
