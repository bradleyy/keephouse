//! Everything the doctor asks a node goes through here, so that one bad node cannot hold up the rest,
//! and a health check cannot change anything.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::check::CheckCx;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, NodeId, NodeState, Result};
use keephouse_keeper::KeeperError;
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::{Instant, sleep, timeout, timeout_at};

use keephouse_core::text::brief;

/// Calls to one node at the same time. Through a provider's command channel each one starts a
/// ClickHouse client on a machine that has other work to do.
const CALLS_PER_NODE: usize = 8;

/// For a call to notice its own timeout, and to have the server cancel the query, before it is dropped.
const GRACE: Duration = Duration::from_secs(5);

/// An error that comes sooner than this kept nobody waiting, so asking again costs little.
const PROMPT: Duration = Duration::from_secs(10);

/// Before a lost first question is asked again.
const PAUSE: Duration = Duration::from_secs(1);

/// The access that checks and `kh status` share during one run.
pub(crate) struct Lines {
    sql: Arc<dyn Sql>,
    exec: Arc<dyn NodeExec>,
    keeper: Arc<dyn Keeper>,
    nodes: Mutex<BTreeMap<NodeId, Arc<Line>>>,
    call: Duration,
}

struct Line {
    slots: Semaphore,
    /// The version, or why there is no answer.
    sql: OnceCell<Result<String>>,
    shell: OnceCell<Result<()>>,
    /// The version, if the process gave one, or why it is not worth waiting for again.
    keeper: OnceCell<Result<Option<String>>>,
}

impl Lines {
    /// No call lasts longer than about `call`.
    pub fn new(cx: &CheckCx, call: Duration) -> Arc<Self> {
        Arc::new(Self {
            sql: cx.sql.clone(),
            exec: cx.exec.clone(),
            keeper: cx.keeper.clone(),
            nodes: Mutex::default(),
            call,
        })
    }

    fn line(&self, node: &Node) -> Arc<Line> {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        let line = nodes.entry(node.id.clone()).or_insert_with(|| {
            let slots = Semaphore::new(CALLS_PER_NODE);
            Arc::new(Line { slots, sql: OnceCell::new(), shell: OnceCell::new(), keeper: OnceCell::new() })
        });
        line.clone()
    }

    /// The versions of the servers and Keepers that were asked anything, by node.
    pub fn versions(&self) -> BTreeMap<NodeId, BTreeSet<String>> {
        let nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        let versions = |line: &Line| {
            let server = line.sql.get().and_then(|answer| answer.as_ref().ok().cloned());
            let keeper = line.keeper.get().and_then(|answer| answer.as_ref().ok().cloned().flatten());
            [server, keeper].into_iter().flatten().collect()
        };
        nodes.iter().map(|(id, line)| (id.clone(), versions(line))).collect()
    }

    async fn limited<T>(&self, node: &Node, limit: Duration, work: impl Future<Output = Result<T>>) -> Result<T> {
        let line = self.line(node);
        let _slot = line.slots.acquire().await.map_err(|e| Error::Other(Box::new(e)))?;
        timeout(limit + GRACE, work)
            .await
            .unwrap_or_else(|_| Err(Error::Timeout { what: format!("{} to answer", node.name), after: limit }))
    }

    /// Whether ClickHouse answers at all, asked once per run. Only this may say that a node is down:
    /// a query on a system table can hang for reasons of its own, such as a Keeper without quorum.
    async fn sql_answers(&self, node: &Node) -> Result<()> {
        powered_on(node)?;
        let line = self.line(node);
        let ask = || async {
            let query = Query::new("SELECT version()").with_timeout(self.call);
            let rows = self.limited(node, self.call, self.sql.query(node, &query)).await?;
            let version = rows.rows.first().and_then(|row| row.first()).and_then(|value| value.as_str());
            version.map(ToOwned::to_owned).ok_or_else(|| Error::Sql {
                node: node.name.clone(),
                code: None,
                message: "the server did not say which version it runs".into(),
            })
        };
        line.sql.get_or_init(|| self.insist(ask)).await.as_ref().map(drop).map_err(copy)
    }

    async fn shell_answers(&self, node: &Node) -> Result<()> {
        powered_on(node)?;
        let line = self.line(node);
        let ask = || async {
            let script = Script::new("check that the node runs commands", "true").with_timeout(self.call);
            match self.limited(node, self.call, self.exec.run(node, &script)).await? {
                output if output.success() => Ok(()),
                Output { status, stderr, .. } => {
                    Err(Error::Exec { node: node.name.clone(), status: status.to_string(), stderr })
                }
            }
        };
        line.shell.get_or_init(|| self.insist(ask)).await.as_ref().map(drop).map_err(copy)
    }

    /// Whether the Keeper process is worth asking. This remembers only a node that kept us waiting: an
    /// error that comes at once is what a Keeper check looks for, and may be gone at its second look.
    async fn keeper_answers(&self, node: &Node) -> Result<()> {
        powered_on(node)?;
        let line = self.line(node);
        let answer = line.keeper.get_or_init(|| async {
            let asked = Instant::now();
            match self.limited(node, self.call, self.keeper.status(node)).await {
                Ok(status) => Ok(Some(status.version)),
                Err(error) if self.kept_waiting(asked) && !keeper_said(&error) => Err(error),
                Err(_) => Ok(None),
            }
        });
        answer.await.as_ref().map(drop).map_err(copy)
    }

    /// Ask a node for the first time. All checks go by the answer, so one lost reply must not decide it.
    async fn insist<T, Fut: Future<Output = Result<T>>>(&self, ask: impl Fn() -> Fut) -> Result<T> {
        let asked = Instant::now();
        match ask().await {
            Err(error) if !self.kept_waiting(asked) && !server_said(&error) => {
                sleep(PAUSE).await;
                ask().await
            }
            answer => answer,
        }
    }

    fn kept_waiting(&self, asked: Instant) -> bool {
        asked.elapsed() >= PROMPT.min(self.call)
    }
}

/// Whether the error is the answer of a ClickHouse server, and not the lack of one.
fn server_said(error: &Error) -> bool {
    matches!(error, Error::Sql { code: Some(_), .. })
}

/// The same for a Keeper process.
fn keeper_said(error: &Error) -> bool {
    matches!(KeeperError::of(error), Some(KeeperError::Refused { .. }))
}

/// An error for each check that asks. A check may want the code: a password that one node alone refuses
/// can mean that this node lost its data directory, and its users with it.
fn copy(error: &Error) -> Error {
    match error {
        Error::Sql { node, code, message } => Error::Sql { node: node.clone(), code: *code, message: message.clone() },
        Error::Timeout { what, after } => Error::Timeout { what: what.clone(), after: *after },
        other => Error::Other(other.to_string().into()),
    }
}

fn powered_on(node: &Node) -> Result<()> {
    let state = match node.state {
        NodeState::Running => return Ok(()),
        NodeState::Pending => "is still starting",
        NodeState::Stopping => "is stopping",
        NodeState::Stopped => "is stopped",
        NodeState::Terminated => "is gone",
    };
    Err(Error::Other(format!("the machine {} {state}", node.name).into()))
}

/// The access one check gets. It remembers which nodes gave no answer, so that a check which drops an
/// error cannot pass for one that saw everything.
#[derive(Clone)]
pub(crate) struct Asker {
    lines: Arc<Lines>,
    /// From here on every call fails at once, so that the check can still say what it has.
    until: Instant,
    late: Arc<AtomicBool>,
    /// Node name to reason.
    silent: Arc<Mutex<BTreeMap<String, String>>>,
}

impl Asker {
    pub fn new(lines: &Arc<Lines>, until: Instant) -> Self {
        Self { lines: lines.clone(), until, late: Arc::default(), silent: Arc::default() }
    }

    /// Whether some call was given up because the time was over.
    pub fn is_late(&self) -> bool {
        self.late.load(Ordering::Relaxed)
    }

    pub fn cx(&self, cx: &CheckCx) -> CheckCx {
        CheckCx {
            topology: cx.topology.clone(),
            clickhouse_cluster: cx.clickhouse_cluster.clone(),
            sql: Arc::new(self.clone()),
            exec: Arc::new(self.clone()),
            keeper: Arc::new(self.clone()),
        }
    }

    pub fn silent(&self) -> BTreeMap<String, String> {
        self.silent.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn note(&self, node: &Node, error: &Error) {
        let mut silent = self.silent.lock().unwrap_or_else(PoisonError::into_inner);
        silent.entry(node.name.clone()).or_insert_with(|| brief(error));
    }

    /// Make a call, once it is known that the node answers calls of this kind. An error from the call
    /// that `says_something` about the cluster is for the check to read. Any other is noted.
    async fn ask<T>(
        &self,
        node: &Node,
        answers: impl Future<Output = Result<()>>,
        limit: Duration,
        call: impl Future<Output = Result<T>>,
        says_something: fn(&Error) -> bool,
    ) -> Result<T> {
        let work = async {
            answers.await.inspect_err(|error| self.note(node, error))?;
            self.lines.limited(node, limit, call).await.inspect_err(|error| {
                if !says_something(error) {
                    self.note(node, error);
                }
            })
        };
        if Instant::now() < self.until
            && let Ok(answer) = timeout_at(self.until, work).await
        {
            return answer;
        }
        self.late.store(true, Ordering::Relaxed);
        let error = Error::Other(format!("the check ran out of time before {} answered", node.name).into());
        self.note(node, &error);
        Err(error)
    }

    async fn ask_keeper<T>(
        &self,
        node: &Node,
        call: impl Future<Output = Result<T>>,
        says_something: fn(&Error) -> bool,
    ) -> Result<T> {
        self.ask(node, self.lines.keeper_answers(node), self.lines.call, call, says_something).await
    }
}

fn forbidden<T>() -> Result<T> {
    Err(Error::Other("a health check may not change anything".into()))
}

#[async_trait]
impl Sql for Asker {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let limit = query.timeout.min(self.lines.call);
        let query = query.clone().with_timeout(limit);
        let call = self.lines.sql.query(node, &query);
        self.ask(node, self.lines.sql_answers(node), limit, call, server_said).await
    }

    async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
        forbidden()
    }
}

#[async_trait]
impl NodeExec for Asker {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let limit = script.timeout.min(self.lines.call);
        let script = script.clone().with_timeout(limit);
        let call = self.lines.exec.run(node, &script);
        self.ask(node, self.lines.shell_answers(node), limit, call, |_| false).await
    }

    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        forbidden()
    }
}

#[async_trait]
impl Keeper for Asker {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        self.ask_keeper(via, self.lines.keeper.members(via), keeper_said).await
    }

    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        // Whatever the reason, a member that gives no status was not seen to be well.
        self.ask_keeper(node, self.lines.keeper.status(node), |_| false).await
    }

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        self.ask_keeper(via, self.lines.keeper.get(via, path), keeper_said).await
    }

    async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
        forbidden()
    }

    async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
        forbidden()
    }

    async fn request_leadership(&self, _: &Node) -> Result<()> {
        forbidden()
    }

    async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
        forbidden()
    }

    async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
        forbidden()
    }

    async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
        forbidden()
    }
}
